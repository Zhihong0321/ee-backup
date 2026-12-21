(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var tables = [];
  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }
  function render() {
    var find = $('schemaSearch').value.trim().toLowerCase();
    var node = $('schema');
    while (node.firstChild) node.removeChild(node.firstChild);
    var shown = tables.filter(function (t) {
      return !find || t.name.toLowerCase().indexOf(find) >= 0
        || t.columns.some(function (c) { return c.name.toLowerCase().indexOf(find) >= 0; });
    });
    $('schemaCount').className = 'muted small';
    $('schemaCount').textContent = shown.length + ' of ' + tables.length + ' tables';
    shown.forEach(function (t) {
      var card = el('details', 'card scroll');
      card.open = Boolean(find) && shown.length <= 10;
      card.appendChild(el('summary', '', t.name + ' (' + t.columns.length + ' columns)'));
      if (t.description) card.appendChild(el('p', 'muted small', t.description));
      var tb = el('table'); var head = el('tr');
      ['Column', 'Type', 'Empty allowed', 'Key', 'Description'].forEach(function (h) { head.appendChild(el('th', '', h)); });
      tb.appendChild(head);
      t.columns.forEach(function (c) {
        var tr = el('tr');
        [c.name, c.type, c.nullable ? 'yes' : 'no',
          [c.is_key ? 'primary key' : '', c.refers_to ? 'refers to ' + c.refers_to : ''].filter(Boolean).join(', ') || '-',
          c.description || '-'].forEach(function (v) { tr.appendChild(el('td', '', v)); });
        tb.appendChild(tr);
      });
      card.appendChild(tb);
      node.appendChild(card);
    });
  }
  $('schemaSearch').addEventListener('input', render);
  fetch('/api/schema', { credentials: 'same-origin' }).then(function (res) {
    if (res.status === 401) { window.location.href = '/login'; }
    return res.json();
  }).then(function (data) {
    tables = data.tables || [];
    render();
    if (data.error) { $('schemaCount').className = 'err'; $('schemaCount').textContent = 'Tables: ' + data.error; }
  }).catch(function (err) { $('schemaCount').className = 'err'; $('schemaCount').textContent = 'Tables not loaded: ' + err.message; });
})();
