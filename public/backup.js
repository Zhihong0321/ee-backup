(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };
  var showAll = false;
  var last = null;

  // Text only, never HTML (same rule as app.js).
  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }
  function show(value) { return value === undefined || value === null || value === '' ? '-' : value; }
  function table(headers, rows) {
    var t = el('table'); var head = el('tr');
    headers.forEach(function (h) { head.appendChild(el('th', '', h)); });
    var thead = el('thead'); thead.appendChild(head); t.appendChild(thead);
    var body = el('tbody');
    rows.forEach(function (cells) {
      var tr = el('tr');
      cells.forEach(function (c) { var td = el('td'); if (c instanceof Node) td.appendChild(c); else td.textContent = String(show(c)); tr.appendChild(td); });
      body.appendChild(tr);
    });
    t.appendChild(body);
    return t;
  }
  function list(title, items) {
    var d = el('details'); d.appendChild(el('summary', 'small', title));
    d.appendChild(el('pre', '', items.join('\n')));
    return d;
  }
  function details(run) {
    var node = el('div', '', run.message || run.step || '-');
    if (run.removed && run.removed.length) node.appendChild(el('div', 'small muted', 'Oldest copy removed: ' + run.removed.join(', ')));
    if (run.missing_count > 0) node.appendChild(list(run.missing_count + ' table(s) of the copy before are not in this one', run.missing_tables || []));
    if (run.errors && run.errors.length) node.appendChild(list(show(run.error_count) + ' error(s)', run.errors));
    return node;
  }

  function render(data) {
    last = data;
    var node = $('backup');
    node.className = '';
    while (node.firstChild) node.removeChild(node.firstChild);
    if (!data || data.error) { node.appendChild(el('div', 'err', 'Backup status ' + ((data && data.error) || 'not available'))); return; }

    var health = data.health || {};
    var level = health.level || 'danger';
    var box = el('div', 'health ' + level);
    box.appendChild(el('strong', '', level === 'ok' ? 'BACKUP OK' : level === 'warning' ? 'BACKUP NEEDS A LOOK' : 'BACKUP PROBLEM'));
    (health.reasons || []).forEach(function (r) { box.appendChild(el('div', '', r)); });
    node.appendChild(box);
    (data.warnings || []).forEach(function (w) { node.appendChild(el('div', 'err', w)); });

    if (data.running) node.appendChild(el('div', 'warn', 'Running now: ' + show(data.step)));
    node.appendChild(el('div', 'small muted', 'From: ' + show(data.source) + '  |  Copies kept on: ' + show(data.server)
      + '  |  Next automatic copy: ' + show(data.next_run) + '  |  ' + show(data.tool)));

    var copies = data.copies || [];
    node.appendChild(el('h3', '', 'Recovery copies (' + copies.length + ' of ' + show(data.max_copies) + ')'));
    if (!copies.length) node.appendChild(el('div', 'muted', 'No copies yet.'));
    else {
      node.appendChild(table(['Taken', 'Database', 'Result', 'Tables', 'Size (MB)', ''], copies.map(function (c) {
        var btn = el('button', 'plain', 'Put in playground');
        btn.type = 'button';
        btn.disabled = Boolean(data.running);
        btn.addEventListener('click', function () {
          if (window.confirm('Replace the playground with the copy taken ' + c.taken + '?\n\nThe playground of now is kept as railway_previous. The railway_previous of now is deleted.')) send({ action: 'refresh', copy: c.name });
        });
        return [c.taken, c.name, el('span', c.status === 'success' ? 'ok' : 'warn', c.status), c.tables, Number(c.size_mb || 0).toLocaleString('en-MY'), btn];
      })));
      node.appendChild(el('div', 'small muted', 'To recover: each copy is a complete, ready database. Point an ERP at the playground server with the database name above, or restore that database into a new Postgres.'));
    }
    if (data.playground) node.appendChild(el('div', 'small muted', 'Playground data is from: ' + show(data.playground.taken)));

    var mirror = data.mirror || {};
    node.appendChild(el('h3', '', 'Second copies outside Railway'));
    if (!(mirror.devices || []).length) {
      node.appendChild(el('div', 'muted', mirror.enabled ? 'No machine has reported yet.' : 'Not set up: BACKUP_MIRROR_KEY is not set on this server.'));
    }
    (mirror.devices || []).forEach(function (d) {
      var card = el('div', 'health ' + d.level);
      card.appendChild(el('strong', '', d.device));
      card.appendChild(el('div', '', d.reason));
      card.appendChild(el('div', 'small muted', 'Last report: ' + show(d.seen) + '  |  Keeps ' + show(d.keep_days) + ' days  |  Free disk: '
        + show(d.free_gb) + ' GB' + (d.doing ? '  |  ' + d.doing : '')));
      node.appendChild(card);
      if (d.holding.length) {
        node.appendChild(table(['Taken', 'Copy', 'File', 'Size (MB)', 'File last checked', 'Also on the backup server'], d.holding.map(function (c) {
          return [c.taken, c.name, el('span', c.ok ? 'ok' : 'err', c.ok ? 'good' : 'damaged'), c.size_mb, c.checked, c.on_hub ? 'yes' : 'no'];
        })));
      }
    });

    var runs = data.runs || [];
    node.appendChild(el('h3', '', 'Runs'));
    if (!runs.length) node.appendChild(el('div', 'muted', 'No runs to show.'));
    else {
      node.appendChild(table(['Started', 'Job', 'Result', 'Minutes', 'Details'],
        (showAll ? runs : runs.slice(0, 7)).map(function (r) {
          var cls = r.status === 'success' ? 'ok' : r.status === 'failed' ? 'err' : 'warn';
          return [r.started || r.id, (r.kind === 'refresh' ? 'Playground' : 'Copy') + ', ' + show(r.trigger), el('span', cls, show(r.status)), r.minutes, details(r)];
        })));
      if (runs.length > 7) {
        var more = el('button', 'plain', showAll ? 'Show fewer' : 'Show all ' + runs.length + ' runs');
        more.type = 'button';
        more.addEventListener('click', function () { showAll = !showAll; render(last); });
        node.appendChild(more);
      }
    }

    $('backupRun').disabled = Boolean(data.running);
  }

  function load() {
    return fetch('/api/backup', { credentials: 'same-origin' }).then(function (res) {
      if (res.status === 401) { window.location.href = '/login'; }
      return res.json();
    }).then(function (data) {
      // Do not redraw while someone reads an opened list.
      if (last && $('backup').querySelector('details[open]')) return;
      render(data);
    }).catch(function (err) { render({ error: 'not loaded: ' + (err && err.message ? err.message : 'network error') }); });
  }

  function send(body) {
    var out = $('backupResult');
    $('backupRun').disabled = true;
    out.textContent = 'Starting...';
    fetch('/api/backup/run', { method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
      .then(function (res) { return res.json(); })
      .then(function (b) { out.className = 'small ' + (b.ok ? 'ok' : 'err'); out.textContent = b.message || b.error || 'No answer'; })
      .catch(function (err) { out.className = 'small err'; out.textContent = 'Not started: ' + err.message; })
      .then(function () { $('backupRun').disabled = false; return load(); });
  }
  $('backupRun').addEventListener('click', function () {
    if (window.confirm('Make a recovery copy of production now? The oldest copy is removed when there are more than 3.')) send({ action: 'copy' });
  });

  load();
  setInterval(load, 15000);
})();
