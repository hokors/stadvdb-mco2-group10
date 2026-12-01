// STADVDB MCO2 Group 10 - web app entry point (same code runs on all 3 nodes).
const express = require('express');
const path = require('path');
const config = require('./src/config');
const db = require('./src/db');
const rides = require('./src/rides');
const { BOROUGHS } = require('./src/router');

const app = express();
app.set('view engine', 'ejs');
app.set('views', path.join(__dirname, 'views'));
app.use(express.urlencoded({ extended: false }));
app.use(express.static(path.join(__dirname, 'public')));

// Values every page can use.
app.use((req, res, next) => {
  res.locals.nodeId = config.NODE_ID;
  res.locals.isolation = db.getIsolationLevel();
  res.locals.msg = req.query.msg || null;
  res.locals.warn = req.query.warn || null;
  res.locals.source = null;
  res.locals.BOROUGHS = BOROUGHS;
  res.locals.PAYMENT_TYPES = rides.PAYMENT_TYPES;
  next();
});

// Wrap async route handlers so errors reach the error page.
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);

// Turn form input into a clean ride object; returns an error message if invalid.
function parseRideForm(body, requireBorough) {
  const r = {
    pickup_datetime: (body.pickup_datetime || '').replace('T', ' '),
    pickup_borough: body.pickup_borough,
    pickup_zone: (body.pickup_zone || '').trim(),
    trip_distance: Number(body.trip_distance),
    fare_amount: Number(body.fare_amount),
    payment_type: body.payment_type,
  };
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(r.pickup_datetime)) r.pickup_datetime += ':00';
  if (!/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(r.pickup_datetime)) return { error: 'Pickup date/time is required.' };
  if (requireBorough && !BOROUGHS.includes(r.pickup_borough)) return { error: 'Choose a borough.' };
  if (!r.pickup_zone) return { error: 'Pickup zone is required.' };
  if (!(r.trip_distance >= 0)) return { error: 'Trip distance must be 0 or more.' };
  if (!(r.fare_amount >= 0)) return { error: 'Fare must be 0 or more.' };
  if (!rides.PAYMENT_TYPES.includes(r.payment_type)) return { error: 'Choose a payment type.' };
  return { ride: r };
}

const qs = (obj) => new URLSearchParams(Object.entries(obj).filter(([, v]) => v)).toString();

// ---------------- Pages ----------------
app.use(require('./src/simulate'));
app.get('/', (req, res) => res.redirect('/rides'));

app.get('/rides', wrap(async (req, res) => {
  const filters = {
    ride_id: req.query.ride_id, borough: req.query.borough, zone: req.query.zone,
    payment_type: req.query.payment_type, date_from: req.query.date_from, date_to: req.query.date_to,
  };
  const page = Math.max(1, parseInt(req.query.page || '1', 10));
  const result = await rides.search(filters, page);
  res.render('rides', { filters, page, ...result, pageSize: 50, filterQs: qs(filters) });
}));

app.get('/rides/new', wrap(async (req, res) => {
  res.render('form', { ride: {}, isNew: true, error: null, zones: await rides.listZones() });
}));

app.post('/rides', wrap(async (req, res) => {
  const { ride, error } = parseRideForm(req.body, true);
  if (error) return res.status(400).render('form', { ride: req.body, isNew: true, error, zones: await rides.listZones() });
  const r = await rides.insertRide(ride);
  res.redirect(`/rides/${r.ride.ride_id}?` + qs({ msg: `Ride ${r.ride.ride_id} added.`, warn: r.warning }));
}));

app.get('/rides/:id', wrap(async (req, res) => {
  const { ride, source } = await rides.getRide(req.params.id);
  if (!ride) return res.status(404).render('error', { message: `Ride ${req.params.id} not found.` });
  res.render('form', { ride, isNew: false, error: null, zones: await rides.listZones(), source });
}));

app.post('/rides/:id', wrap(async (req, res) => {
  const { ride, error } = parseRideForm(req.body, false);
  if (error) {
    const { ride: current } = await rides.getRide(req.params.id);
    return res.status(400).render('form', { ride: { ...current, ...req.body }, isNew: false, error, zones: await rides.listZones() });
  }
  const r = await rides.updateRide(req.params.id, ride);
  if (!r) return res.status(404).render('error', { message: `Ride ${req.params.id} not found.` });
  res.redirect(`/rides/${req.params.id}?` + qs({ msg: 'Ride updated.', warn: r.warning }));
}));

app.post('/rides/:id/delete', wrap(async (req, res) => {
  const r = await rides.deleteRide(req.params.id);
  if (!r) return res.status(404).render('error', { message: `Ride ${req.params.id} not found.` });
  res.redirect('/rides?' + qs({ msg: `Ride ${req.params.id} deleted.`, warn: r.warning }));
}));

app.get('/reports', wrap(async (req, res) => {
  res.render('reports', await rides.reports());
}));

app.get('/status', wrap(async (req, res) => {
  const nodes = [];
  for (const id of [1, 2, 3]) {
    const up = await db.ping(id);
    let count = null;
    if (up) [{ n: count }] = await db.query(id, 'SELECT COUNT(*) AS n FROM rides');
    nodes.push({ id, ...config.nodes[id], up, count });
  }
  res.render('status', { nodes, levels: config.ISOLATION_LEVELS });
}));

app.post('/status/isolation', (req, res) => {
  db.setIsolationLevel(req.body.level);
  res.redirect('/status?msg=' + encodeURIComponent(`Isolation level set to ${req.body.level} on this node.`));
});

app.use(require('./src/simulate'));

// ---------------- Errors ----------------
app.use((err, req, res, next) => {
  console.error(err);
  const message = db.isNodeDown(err)
    ? 'This request needs a database node that is temporarily down, so it could not be completed. Please try again shortly.'
    : `Something went wrong: ${err.message}`;
  res.status(503).render('error', { message });
});

app.listen(config.PORT, () => {
  console.log(`MCO2 app (Node ${config.NODE_ID}) listening on port ${config.PORT}, isolation ${db.getIsolationLevel()}`);
});
