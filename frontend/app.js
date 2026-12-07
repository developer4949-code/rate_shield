const $ = (id) => document.getElementById(id);
const fmt = (n) => new Intl.NumberFormat().format(n || 0);

function render(data) {
  $('total').textContent = fmt(data.total);
  $('allowed').textContent = fmt(data.allowed);
  $('blocked').textContent = fmt(data.blocked);
  $('shard-count').textContent = data.shards.filter(s => s.healthy).length;
  $('allow-rate').textContent = data.total ? `${Math.round(data.allowed / data.total * 100)}% success rate` : '—';
  $('shards').innerHTML = data.shards.map(s => `<div class="row"><i></i><span>${s.name}</span><small>${s.healthy ? 'HEALTHY' : 'OFFLINE'}</small></div>`).join('');
  $('backends').innerHTML = data.backends.map(b => `<div class="backend"><strong>${b.name}</strong><small>${b.active} active · weight ${b.weight}</small><div class="meter"><b style="width:${Math.min(100, Math.max(8, b.active * 18))}%"></b></div></div>`).join('');
  $('last-sync').textContent = `updated ${new Date().toLocaleTimeString([], {hour:'2-digit', minute:'2-digit'})}`;
}

async function refresh() { try { render(await (await fetch('/api/metrics')).json()); } catch (_) { $('last-sync').textContent = 'offline'; } }
$('send').addEventListener('click', async () => {
  const button = $('send'); button.disabled = true; button.textContent = 'CHECKING…';
  try {
    const response = await fetch('/api/check', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({client_id:$('client-id').value || 'anonymous', cost:Number($('cost').value) || 1})});
    const data = await response.json(); const result = $('result');
    result.className = `result ${data.allowed ? 'ok' : 'error'}`;
    result.innerHTML = data.allowed ? `✓ ALLOWED &nbsp;·&nbsp; routed to <b>${data.backend}</b> via ${data.shard}<br><span>${data.remaining} requests remaining</span>` : `× BLOCKED &nbsp;·&nbsp; ${data.reason}<br><span>retry in ${data.retry_after}s</span>`;
    refresh();
  } finally { button.disabled = false; button.innerHTML = 'CHECK LIMIT <span>↗</span>'; }
});
refresh(); setInterval(refresh, 2500);
