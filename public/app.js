(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };
  var state = { data: null, pending: null, busy: false, appOptions: '' };

  // Every value from the server is written with textContent, never as HTML:
  // user agents and paths come from the caller and are not trusted.
  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }
  function clear(node) { while (node.firstChild) node.removeChild(node.firstChild); return node; }
  function num(value) { var n = Number(value); return Number.isFinite(n) ? n.toLocaleString('en-MY') : '0'; }
  function when(value) {
    if (!value) return '-';
    var d = new Date(value);
    if (isNaN(d.getTime())) return String(value);
    return d.toLocaleString('en-MY', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  }
  function sectionError(node, section) {
    if (section && section.error) { clear(node).appendChild(el('div', 'err', section.error)); return true; }
    if (!section) { clear(node).appendChild(el('div', 'err', 'not available')); return true; }
    return false;
  }
  function levelName(level) {
    var levels = (state.data && state.data.levels) || [];
    for (var i = 0; i < levels.length; i += 1) if (levels[i].level === level) return levels[i].name;
    return level === null || level === undefined ? '-' : 'Level ' + level;
  }
  function appName(id) {
    var items = (state.data && state.data.apps && state.data.apps.items) || [];
    for (var i = 0; i < items.length; i += 1) if (items[i].app === id) return items[i].name;
    return id;
  }

  function table(headers, rows) {
    var t = el('table');
    var thead = el('thead'); var hr = el('tr');
    headers.forEach(function (h) { hr.appendChild(el('th', h.num ? 'num' : '', h.label)); });
    thead.appendChild(hr); t.appendChild(thead);
    var tbody = el('tbody');
    rows.forEach(function (cells) {
      var tr = el('tr');
      cells.forEach(function (cell, i) {
        var td = el('td', headers[i].num ? 'num' : (headers[i].cls || ''));
        if (cell instanceof Node) td.appendChild(cell); else td.textContent = cell === undefined || cell === null ? '' : String(cell);
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
    t.appendChild(tbody);
    return t;
  }

  function reasonsNode(reasons) {
    if (!reasons || !reasons.length) return el('span', 'muted', '-');
    var ul = el('ul', 'reasons');
    reasons.forEach(function (r) { ul.appendChild(el('li', '', r)); });
    return ul;
  }

  var IP_HEADERS = [
    { label: 'IP address', cls: 'ip' }, { label: 'ERP', cls: 'nw' }, { label: 'Requests', num: true }, { label: 'Refused', num: true },
    { label: 'Not found', num: true }, { label: 'Errors', num: true }, { label: 'Stopped by brake', num: true },
    { label: 'Why flagged', cls: 'why' }, { label: 'Last page', cls: 'path' }, { label: 'User', cls: 'nw' }, { label: 'Browser / tool', cls: 'ua' }, { label: 'Last seen', cls: 'small nw' }
  ];
  function ipRows(items) {
    return items.map(function (r) {
      var apps = el('span');
      String(r.apps || '').split(',').forEach(function (a) { if (a.trim()) apps.appendChild(el('div', '', appName(a.trim()))); });
      return [r.ip, apps, num(r.hits), num(r.auth_fail), num(r.not_found), num(r.s5xx), num(r.blocked),
        reasonsNode(r.reasons), r.last_path || '', r.last_user_id || '-', r.last_user_agent || '-', when(r.last_seen)];
    });
  }
  function ipTable(items) {
    var t = table(IP_HEADERS, ipRows(items));
    t.className = 'wide';
    return t;
  }
  function renderIpTable(node, section, emptyText) {
    if (sectionError(node, section)) return;
    var items = section.items || [];
    clear(node);
    if (!items.length) { node.appendChild(el('div', 'muted', emptyText)); return; }
    node.appendChild(ipTable(items));
  }

  function levelButton(level, label, target, targetName) {
    var btn = el('button', 'b' + level.level, label);
    btn.type = 'button';
    btn.addEventListener('click', function () { askConfirm(level, target, targetName); });
    return btn;
  }

  function renderSetup(setup) {
    var node = clear($('setup'));
    if (!setup || setup.error) return;
    if (!setup.agent_key_set) node.appendChild(el('div', 'notice', 'SECURITY_AGENT_KEY is not set on this server. No ERP can report or read its brake until it is set.'));
  }

  function renderApps(apps) {
    var node = clear($('apps'));
    var all = clear($('allButtons'));
    if (sectionError(node, apps)) return;
    var levels = (state.data && state.data.levels) || [];
    (apps.items || []).forEach(function (item) {
      var level = Number(item.brake.level) || 0;
      var card = el('div', 'app l' + level);
      var head = el('div', 'head');
      head.appendChild(el('h3', '', item.name));
      head.appendChild(el('span', 'state', level === 0 ? 'NORMAL' : 'BRAKE ON: ' + levelName(level).toUpperCase()));
      card.appendChild(head);

      var info = el('div', 'info small');
      var agent = item.agent || {};
      var contact;
      if (!agent.ever_reported) contact = el('span', 'err', 'Agent has never reported: this ERP is NOT monitored and its brake does NOT work yet.');
      else if (!agent.connected) contact = el('span', 'err', 'NO CONTACT from this ERP for ' + num(agent.seconds_since_report) + ' seconds (last ' + when(agent.last_sync_at) + '). A brake change will not reach it until it reports again.');
      else contact = el('span', 'ok', 'Agent connected (reported ' + num(agent.seconds_since_report) + ' s ago).');
      info.appendChild(contact);
      if (agent.connected) {
        info.appendChild(document.createTextNode('  '));
        info.appendChild(agent.level_applied
          ? el('span', 'ok', 'Level applied by the ERP.')
          : el('span', 'warn', 'Waiting for the ERP to apply this level (it now has: ' + levelName(agent.applied_level) + ').'));
      }
      var parts = [];
      if (item.brake.changed_at) parts.push('Changed ' + when(item.brake.changed_at) + (item.brake.changed_by ? ' by ' + item.brake.changed_by : ''));
      if (item.brake.note) parts.push('Reason: ' + item.brake.note);
      if (level > 0) {
        parts.push('Requests stopped: ' + num(agent.blocked_since_change));
        parts.push('Logins refused: ' + num(agent.refused_logins_since_change));
      }
      if (item.brake.saved === false) parts.push('NOT SAVED to the database yet (active in memory, retrying)');
      if (parts.length) info.appendChild(el('div', 'muted', parts.join('  |  ')));
      card.appendChild(info);

      var buttons = el('div', 'buttons');
      levels.forEach(function (l) {
        var btn = levelButton(l, l.level === 0 ? 'Release brake' : l.name, item.app, item.name);
        btn.disabled = l.level === level || state.busy;
        buttons.appendChild(btn);
      });
      card.appendChild(buttons);
      node.appendChild(card);
    });

    levels.forEach(function (l) {
      var btn = levelButton(l, l.level === 0 ? 'Release all' : l.name, 'all', 'ALL ERPs');
      btn.disabled = state.busy;
      all.appendChild(btn);
    });

    var what = el('ul', 'what');
    levels.forEach(function (l) { if (l.level > 0) what.appendChild(el('li', '', l.name + ': ' + l.stops)); });
    node.appendChild(what);

    // Keep the monitoring filter in step with the app list, without losing the choice.
    var select = $('appFilter');
    var signature = (apps.items || []).map(function (a) { return a.app; }).join('|');
    if (signature !== state.appOptions) {
      var chosen = select.value;
      clear(select);
      var allOption = el('option', '', 'All ERPs'); allOption.value = 'all'; select.appendChild(allOption);
      (apps.items || []).forEach(function (a) { var o = el('option', '', a.name); o.value = a.app; select.appendChild(o); });
      select.value = chosen;
      if (select.value !== chosen) select.value = 'all';
      state.appOptions = signature;
    }
  }

  function askConfirm(level, target, targetName) {
    state.pending = { level: level, target: target, targetName: targetName };
    $('confirmTitle').textContent = level.level === 0
      ? 'Release the brake of ' + targetName + ' and go back to Normal?'
      : 'Switch ' + targetName + ' to "' + level.name + '"?';
    $('confirmText').textContent = level.stops;
    var yes = $('confirmYes');
    yes.className = 'b' + level.level;
    yes.textContent = level.level === 0 ? 'Yes, release' : 'Yes, switch now';
    $('confirm').hidden = false;
    $('note').focus();
  }

  function closeConfirm() {
    state.pending = null;
    $('confirm').hidden = true;
    $('note').value = '';
  }

  function applyBrake() {
    var pending = state.pending;
    if (!pending || state.busy) return;
    state.busy = true;
    var result = $('brakeResult');
    result.className = 'small result muted';
    result.textContent = 'Changing...';
    fetch('/api/brake', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' },
      body: JSON.stringify({ app: pending.target, level: pending.level.level, note: $('note').value })
    }).then(function (res) {
      if (res.status === 401) { window.location.href = '/login'; }
      return res.json().catch(function () { return {}; }).then(function (body) { return { res: res, body: body }; });
    }).then(function (out) {
      state.busy = false;
      if (!out.res.ok || !out.body.ok) {
        result.className = 'small result err';
        result.textContent = 'Brake NOT changed: ' + (out.body.error || ('HTTP ' + out.res.status));
        return;
      }
      result.className = 'small result ' + (out.body.saved ? 'ok' : 'warn');
      result.textContent = pending.targetName + ' is now "' + pending.level.name + '". '
        + (out.body.saved ? 'Saved. It reaches the ERP within 10 seconds.' : 'Active in memory but NOT saved to the database yet; the hub retries every 10 seconds.');
      closeConfirm();
      load();
    }).catch(function (err) {
      state.busy = false;
      result.className = 'small result err';
      result.textContent = 'Brake NOT changed: ' + (err && err.message ? err.message : 'network error');
    });
  }

  function renderTotals(totals) {
    var node = $('totals');
    if (sectionError(node, totals)) return;
    clear(node);
    var tiles = el('div', 'tiles');
    [
      ['Requests', totals.hits], ['Different IP addresses', totals.callers],
      ['Refused (401/403)', totals.auth_fail], ['Not found (404)', totals.not_found],
      ['Server errors (5xx)', totals.s5xx], ['Attack-scanner requests', totals.probe_hits],
      ['Login attempts', totals.login_hits], ['Stopped by brake', totals.blocked]
    ].forEach(function (pair) {
      var tile = el('div', 'tile');
      tile.appendChild(el('div', 'n', num(pair[1])));
      tile.appendChild(el('div', 'l', pair[0]));
      tiles.appendChild(tile);
    });
    node.appendChild(tiles);
  }

  function renderLive(live) {
    var node = $('live');
    if (sectionError(node, live)) return;
    clear(node);
    node.appendChild(el('div', 'small', num(live.requests) + ' request(s) from ' + num(live.callers) + ' IP address(es).'));
    if ((live.items || []).length) node.appendChild(ipTable(live.items));
  }

  function renderTimeline(timeline) {
    var node = $('timeline');
    if (sectionError(node, timeline)) return;
    $('timelineTitle').textContent = timeline.unit === 'day' ? 'Requests per day' : 'Requests per hour';
    clear(node);
    var items = timeline.items || [];
    if (!items.length) { node.appendChild(el('div', 'muted', 'No requests recorded in this period yet.')); return; }
    var headers = [
      { label: timeline.unit === 'day' ? 'Day' : 'Hour' }, { label: 'Requests', num: true }, { label: 'IP addresses', num: true },
      { label: 'Refused', num: true }, { label: 'Not found', num: true }, { label: 'Errors', num: true },
      { label: 'Scanner', num: true }, { label: 'Stopped by brake', num: true }
    ];
    var rows = items.map(function (r) {
      var d = new Date(r.bucket);
      var label = isNaN(d.getTime()) ? String(r.bucket) : (timeline.unit === 'day'
        ? d.toLocaleDateString('en-MY', { day: '2-digit', month: 'short', year: 'numeric' })
        : d.toLocaleString('en-MY', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', hour12: false }));
      return [label, num(r.hits), num(r.callers), num(r.auth_fail), num(r.not_found), num(r.s5xx), num(r.probe_hits), num(r.blocked)];
    });
    node.appendChild(table(headers, rows));
  }

  function renderHistory(history) {
    var node = $('history');
    if (sectionError(node, history)) return;
    clear(node);
    var items = history.items || [];
    if (!items.length) { node.appendChild(el('div', 'muted', 'The brake has never been changed.')); return; }
    node.appendChild(table(
      [{ label: 'When' }, { label: 'ERP' }, { label: 'From' }, { label: 'To' }, { label: 'By' }, { label: 'IP address' }, { label: 'Reason' }],
      items.map(function (r) { return [when(r.at), appName(r.app), levelName(r.previous_level), levelName(r.level), r.actor || '-', r.actor_ip || '-', r.note || '-']; })
    ));
  }

  function renderHub(hub) {
    var node = $('hub');
    if (sectionError(node, hub)) return;
    clear(node);
    var dbText = hub.last_write_ok === true ? 'Writing to the database: OK'
      : hub.last_write_ok === false ? 'Writing to the database: FAILED'
      : 'Writing to the database: nothing written yet since start';
    node.appendChild(el('div', hub.last_write_ok === false ? 'err' : 'ok', dbText));
    node.appendChild(el('div', hub.brake_levels_loaded ? 'ok' : 'err', hub.brake_levels_loaded
      ? 'Brake levels read from the database: yes'
      : 'Brake levels NOT read from the database yet: ERPs keep the level they already have'));
    node.appendChild(el('div', 'small muted', 'Last write: ' + when(hub.last_write_at)
      + '  |  Waiting for retry: ' + num(hub.waiting_for_retry)
      + '  |  Rows lost (retry buffer full): ' + num(hub.rows_lost)
      + '  |  Rows not usable: ' + num(hub.rows_rejected)
      + '  |  Kept ' + num(hub.retention_days) + ' days'));
    if (hub.last_error) node.appendChild(el('div', 'err small', 'Last error: ' + hub.last_error + ' (' + when(hub.last_error_at) + ')'));
    if (state.data && state.data.my_ip) node.appendChild(el('div', 'small muted', 'Your IP address: ' + state.data.my_ip));
  }

  function render(data) {
    state.data = data;
    $('generated').textContent = 'Updated ' + when(data.generated_at);
    renderSetup(data.setup);
    renderApps(data.apps);
    renderTotals(data.totals);
    renderLive(data.live);
    renderIpTable($('suspicious'), data.suspicious, 'No suspicious activity found in this period.');
    renderIpTable($('top'), data.top, 'No requests recorded in this period yet.');
    renderTimeline(data.timeline);
    renderHistory(data.history);
    renderHub(data.hub);
  }

  function load() {
    var url = '/api/overview?hours=' + encodeURIComponent($('hours').value) + '&app=' + encodeURIComponent($('appFilter').value);
    return fetch(url, { credentials: 'same-origin', headers: { 'Accept': 'application/json' } }).then(function (res) {
      if (res.status === 401) { window.location.href = '/login'; throw new Error('not logged in'); }
      return res.json().catch(function () { return {}; }).then(function (body) {
        if (!res.ok) throw new Error(body.error || ('HTTP ' + res.status));
        return body;
      });
    }).then(function (data) {
      $('message').hidden = true;
      $('content').hidden = false;
      try { render(data); } catch (err) {
        $('message').hidden = false;
        $('message').className = 'err';
        $('message').textContent = 'Part of the page could not be drawn: ' + (err && err.message ? err.message : err);
      }
    }).catch(function (err) {
      $('message').hidden = false;
      $('message').className = 'err';
      $('message').textContent = 'Data not loaded: ' + (err && err.message ? err.message : 'network error') + '. The page tries again every 15 seconds.';
    });
  }

  $('hours').addEventListener('change', load);
  $('appFilter').addEventListener('change', load);
  $('refresh').addEventListener('click', load);
  $('confirmYes').addEventListener('click', applyBrake);
  $('confirmNo').addEventListener('click', closeConfirm);
  $('logout').addEventListener('click', function () {
    fetch('/api/logout', { method: 'POST', credentials: 'same-origin' }).then(function () { window.location.href = '/login'; });
  });
  load();
  // Refreshes by itself, but never while a brake confirmation is open.
  setInterval(function () { if (!state.pending && !state.busy) load(); }, 15000);
})();
