(function () {
  'use strict';
  var form = document.getElementById('form');
  var error = document.getElementById('error');
  form.addEventListener('submit', function (event) {
    event.preventDefault();
    error.textContent = '';
    fetch('/api/login', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' },
      body: JSON.stringify({ password: document.getElementById('password').value })
    }).then(function (res) {
      return res.json().catch(function () { return {}; }).then(function (body) {
        if (res.ok && body.ok) { window.location.href = '/'; return; }
        error.textContent = body.error || ('Login failed (HTTP ' + res.status + ')');
      });
    }).catch(function (err) {
      error.textContent = 'Login failed: ' + (err && err.message ? err.message : 'network error');
    });
  });
})();
