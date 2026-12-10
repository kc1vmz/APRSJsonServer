const txField = id => document.getElementById(id);
let txSubmission;
let txBusy = false;
let txConnections = [];
let txServer;
let txDiscoveryRevision = 0;
let txEmptyMessage = 'Configure a server on the Configuration page.';

async function transmitServerUrl() {
  const status = await api('status');
  let stream = ['Connected', 'Connecting'].includes(status.state) ? status.streamUrl : null;
  if (!stream) {
    stream = txField('stream').value.trim() || txField('feed').value;
    if (!stream) {
      const port = txField('server-port').valueAsNumber;
      if (!txField('server-address').value.trim() || !Number.isInteger(port) || port < 1 || port > 65535)
        return null;
      stream = selectedStreamUrl();
    }
  }
  return new URL(new URL(stream).origin).href;
}

function txAvailable(feed) {
  return feed && feed.txEnabled !== false && feed.active !== false
    && (!feed.health || feed.health === 'CONNECTED');
}

function updateTxConnection() {
  const feed = txConnections.find(item => item.id === txField('tx-destination').value);
  txField('tx-send').disabled = txBusy || !txAvailable(feed);
  if (!feed) txField('tx-connection-status').textContent = txEmptyMessage;
  else {
    const state = feed.txEnabled === false ? 'TX disabled' : feed.active === false ? 'Paused' : feed.health || '';
    txField('tx-connection-status').textContent = 'Connection: ' + feed.label + (state ? ' · ' + state : '');
  }
}

function resetTxConnections() {
  txDiscoveryRevision++;
  txConnections = [];
  txServer = undefined;
  txEmptyMessage = 'Configure a server on the Configuration page, then refresh connections.';
  txField('tx-destination').replaceChildren();
  txField('tx-destination-label').hidden = true;
  txField('tx-destination').disabled = true;
  updateTxConnection();
}

async function txRequest(path, body) {
  const response = await fetch('/client/' + path, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)
  });
  const result = await response.json();
  txField('tx-result').textContent = JSON.stringify(result, null, 2);
  if (!response.ok) throw new Error(result.message || result.reason || 'Transmission request failed');
  return result;
}

async function txRun(work) {
  if (txBusy) return;
  txBusy = true;
  txField('tx-compose').querySelectorAll('button').forEach(button => { button.disabled = true; });
  try {
    await work();
  } catch (error) {
    txField('tx-result').textContent += '\n' + error.message;
  } finally {
    txBusy = false;
    txField('tx-compose').querySelectorAll('button').forEach(button => { button.disabled = false; });
    updateTxConnection();
  }
}

function txRequestId() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return [...bytes].map(value => value.toString(16).padStart(2, '0')).join('');
}

async function loadTxConnections() {
  const revision = ++txDiscoveryRevision;
  const server = await transmitServerUrl();
  if (revision !== txDiscoveryRevision) return;
  if (!server) {
    txEmptyMessage = 'Configure a server on the Configuration page before transmitting.';
    updateTxConnection();
    return;
  }
  const response = await fetch('/client/discover', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({url: server})
  });
  const feeds = await response.json();
  if (revision !== txDiscoveryRevision) return;
  if (!response.ok) throw new Error(feeds.message || 'Discovery failed');
  const previous = txField('tx-destination').value;
  txConnections = feeds.filter(feed => feed.id !== 'all');
  txEmptyMessage = 'No communication connections are configured on this server.';
  txServer = server;
  txField('tx-destination').replaceChildren(...txConnections.map(feed => {
    const state = feed.txEnabled === false ? 'TX disabled' : feed.active === false ? 'Paused' : feed.health || '';
    const option = new Option([feed.label, feed.type, state].filter(Boolean).join(' · '), feed.id);
    option.disabled = !txAvailable(feed);
    return option;
  }));
  const chosen = txConnections.find(feed => feed.id === previous && txAvailable(feed))
    || txConnections.find(txAvailable) || txConnections[0];
  if (chosen) txField('tx-destination').value = chosen.id;
  txField('tx-destination-label').hidden = txConnections.length < 2;
  txField('tx-destination').disabled = txConnections.length < 2;
  updateTxConnection();
}

txField('tx-load').onclick = () => txRun(async () => {
  txField('tx-result').textContent = '';
  resetTxConnections();
  await loadTxConnections();
});
txField('tx-destination').onchange = updateTxConnection;
for (const id of ['server-address', 'server-port', 'server-scheme'])
  txField(id).addEventListener('input', resetTxConnections);
window.addEventListener('hashchange', () => {
  if (location.hash === '#transmit-page') txField('tx-load').click();
});
if (location.hash === '#transmit-page') txField('tx-load').click();
txField('tx-compose').onsubmit = event => {
  event.preventDefault();
  txRun(async () => {
    const server = await transmitServerUrl();
    const selected = txConnections.find(feed => feed.id === txField('tx-destination').value);
    if (txServer !== server || !txAvailable(selected))
      throw new Error('Refresh connections and select an available transmit connection');
    txSubmission = {server, connectionId: txField('tx-destination').value,
      packet: txField('tx-packet').value, requestId: txRequestId()};
    txField('tx-request-id').value = txSubmission.requestId;
    await txRequest('tx', {...txSubmission, token: txField('tx-api-token').value});
  });
};
txField('tx-retry').onclick = () => txRun(async () => {
  if (!txSubmission) throw new Error('Send a request first');
  await txRequest('tx', {...txSubmission, token: txField('tx-api-token').value});
});
txField('tx-check').onclick = () => txRun(async () => {
  if (!txSubmission) throw new Error('Send a request first');
  await txRequest('tx/status', {...txSubmission, token: txField('tx-api-token').value});
});
