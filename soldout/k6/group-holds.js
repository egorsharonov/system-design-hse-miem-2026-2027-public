import { check } from 'k6';
import exec from 'k6/execution';
import http from 'k6/http';
import { Counter, Rate } from 'k6/metrics';
import { BASE_URL, EVENT_ID, EVENT_NO, SEATS_PER_EVENT, SECTORS_PER_EVENT, sectorID, uuid } from './lib.js';

const GROUP_SIZE = 4;
const HOT_SECTORS = 4;
const COLD_SECTORS = SECTORS_PER_EVENT - 2 - HOT_SECTORS;
const SEATS_PER_ROW = 50;
const ROWS_PER_SECTOR = 20;

if (EVENT_NO !== 2 || EVENT_ID !== '10000000-0000-4000-8000-000000000002' || COLD_SECTORS < 1) {
  throw new Error('Для сценария V3 нужны мероприятие 2 и минимум 5 сидячих секторов, см. make group-holds');
}

const serverErrors = new Rate('server_errors');
const groupAccepted = new Rate('group_accepted');
const groupNoAdjacent = new Rate('group_no_adjacent');
const groupSeatHeld = new Rate('group_seat_held');
const pspDeclines = new Rate('psp_declines');
const responseErrorCodes = new Counter('response_error_codes');
const allowPspDeclines = __ENV.GROUP_ALLOW_PSP_DECLINES === '1';

export const options = {
  scenarios: {
    group_holds: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.GROUP_RATE || 60),
      timeUnit: '1s',
      duration: __ENV.GROUP_DURATION || '60s',
      preAllocatedVUs: Number(__ENV.GROUP_PREALLOCATED_VUS || 96),
      maxVUs: Number(__ENV.GROUP_MAX_VUS || 192),
      gracefulStop: '10s',
    },
  },
  thresholds: {
    checks: ['rate==1'],
    server_errors: ['rate==0'],
    dropped_iterations: ['count==0'],
    group_accepted: ['rate>=0.99'],
    'http_req_duration{name:queue_join}': ['p(99)<=200'],
    'http_req_duration{name:group_hold}': ['p(99)<=300'],
    'http_req_duration{name:group_hold,status:201}': ['p(99)<=300'],
    'http_req_duration{name:order}': ['p(99)<=350'],
    'http_req_duration{name:pay}': ['p(99)<=800'],
    'http_req_duration{name:tickets}': ['p(99)<=250'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function workload(iteration) {
  const batch = Math.floor(iteration / 25);
  const offset = iteration % 25;
  // Пять соседних запросов в один горячий сектор, затем двадцать в остальные сидячие секторы.
  const sectorNo = offset < 5 ? (batch % HOT_SECTORS) + 1 : HOT_SECTORS + 1 + ((20 * batch + offset - 5) % COLD_SECTORS);
  return { sectorNo, checkout: offset % 5 === batch % 5 };
}

function request(method, path, step, body, headers = {}) {
  const res = http.request(method, `${BASE_URL}${path}`, body === null ? null : JSON.stringify(body), {
    redirects: 0,
    tags: { name: step },
    headers: { 'Content-Type': 'application/json', ...headers },
  });
  const status = res.status;
  serverErrors.add(status >= 500 && status < 600);
  let payload = null;
  try {
    payload = res.json();
  } catch (_) {
    // Транспортный сбой или не-JSON всё равно попадёт в метрики и не прервёт сценарий.
  }
  const code = payload?.error?.code;
  if (status === 0 || status >= 400) {
    responseErrorCodes.add(1, { step, status: String(status), code: code || (status === 0 ? 'transport' : 'unknown') });
  }
  return { status, payload, code };
}

function validID(value) {
  return typeof value === 'string' && /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value);
}

function distinct(values) {
  return new Set(values).size === values.length;
}

function sameItems(actual, expected) {
  return Array.isArray(actual) && actual.length === expected.length && expected.every((item) => actual.includes(item));
}

function validGroup(group, userID, sectorNo, sector) {
  if (!group || !validID(group.id) || group.event_id !== EVENT_ID || group.sector_id !== sector || group.user_id !== userID) {
    return false;
  }
  const { row, first_seat: firstSeat, seats } = group;
  if (!Number.isInteger(row) || row < 1 || row > ROWS_PER_SECTOR || !Number.isInteger(firstSeat) ||
      firstSeat < 1 || firstSeat + GROUP_SIZE - 1 > SEATS_PER_ROW || !Array.isArray(seats) || seats.length !== GROUP_SIZE) {
    return false;
  }
  const firstSeatID = (EVENT_NO - 1) * SEATS_PER_EVENT + (sectorNo - 1) * ROWS_PER_SECTOR * SEATS_PER_ROW +
    (row - 1) * SEATS_PER_ROW + firstSeat;
  return Date.parse(group.expires_at) > Date.now() &&
    seats.every((seat, i) => seat && seat.seat_id === firstSeatID + i && validID(seat.hold_id)) &&
    distinct(seats.map((seat) => seat.hold_id));
}

function validOrder(order, status, userID, holdIDs, seatIDs) {
  return order && validID(order.id) && order.status === status && order.event_id === EVENT_ID && order.user_id === userID &&
    Number.isSafeInteger(order.amount_minor) && order.amount_minor > 0 &&
    sameItems(order.hold_ids, holdIDs) && sameItems(order.seat_ids, seatIDs);
}

function validTickets(tickets, orderID, seatIDs) {
  return Array.isArray(tickets) && tickets.every((ticket) => ticket && validID(ticket.id) &&
      ticket.order_id === orderID && ticket.event_id === EVENT_ID && typeof ticket.code === 'string' && ticket.code.length > 0) &&
    sameItems(tickets.map((ticket) => ticket.seat_id), seatIDs) &&
    distinct(tickets.map((ticket) => ticket.id)) && distinct(tickets.map((ticket) => ticket.code));
}

function sampledTraceParent() {
  const traceID = uuid().replace(/-/g, '');
  const spanID = uuid().replace(/-/g, '').slice(-16);
  return `00-${traceID}-${spanID}-01`;
}

export default function () {
  const { sectorNo, checkout } = workload(exec.scenario.iterationInTest);
  const sector = sectorID(sectorNo);
  const userID = uuid();

  const join = request('POST', `/v1/events/${EVENT_ID}/queue/join`, 'queue_join', { user_id: userID });
  if (!check(join, { 'вход: 200 и токен пользователя для мероприятия': (r) =>
    r.status === 200 && r.payload?.event_id === EVENT_ID && r.payload?.user_id === userID &&
    typeof r.payload?.token === 'string' && r.payload.token.length > 0 })) return;

  const group = request('POST', '/v1/holds/group', 'group_hold', {
    event_id: EVENT_ID, sector_id: sector, user_id: userID, count: GROUP_SIZE,
  }, {
    'Idempotency-Key': uuid(),
    'X-Admission-Token': join.payload.token,
    traceparent: sampledTraceParent(),
  });
  const accepted = group.status === 201;
  const noAdjacent = group.status === 409 && group.code === 'no_adjacent_seats';
  const seatHeld = group.status === 409 && group.code === 'seat_held';
  groupAccepted.add(accepted);
  groupNoAdjacent.add(noAdjacent);
  groupSeatHeld.add(seatHeld);
  const groupOK = check(group, { 'группа: четыре смежных места или допустимый конфликт': (r) =>
    noAdjacent || seatHeld || (accepted && validGroup(r.payload, userID, sectorNo, sector)) });
  if (!groupOK || !accepted || !checkout) return;

  const holdIDs = group.payload.seats.map((seat) => seat.hold_id);
  const seatIDs = group.payload.seats.map((seat) => seat.seat_id);
  const order = request('POST', '/v1/orders', 'order', { user_id: userID, hold_ids: holdIDs }, { 'Idempotency-Key': uuid() });
  if (!check(order, { 'заказ: 201 pending и все места группы': (r) =>
    r.status === 201 && validOrder(r.payload, 'pending', userID, holdIDs, seatIDs) })) return;

  const pay = request('POST', `/v1/orders/${order.payload.id}/pay`, 'pay', null, { 'Idempotency-Key': uuid() });
  const declined = pay.status === 402 && pay.code === 'payment_failed';
  pspDeclines.add(declined);
  const payOK = check(pay, { 'оплата: 200 paid, тот же заказ, места и сумма': (r) =>
    (allowPspDeclines && declined) || (r.status === 200 && validOrder(r.payload, 'paid', userID, holdIDs, seatIDs) &&
      r.payload.id === order.payload.id && r.payload.amount_minor === order.payload.amount_minor) });
  if (!payOK || declined) return;

  const tickets = request('GET', `/v1/users/${userID}/tickets`, 'tickets', null);
  check(tickets, { 'билеты: 200 и четыре уникальных билета на места заказа': (r) =>
    r.status === 200 && validTickets(r.payload?.tickets, order.payload.id, seatIDs) });
}
