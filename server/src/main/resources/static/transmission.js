const tx = id => document.getElementById(id);
let txSources = [];
let txAction;
let txSaving = false;
let txLoadRevision = 0;

async function txApi(path, method = 'GET', body) {
  const response = await fetch('/manage/tx' + path, {
    method, headers: {'Content-Type': 'application/json'},
    body: body === undefined ? undefined : JSON.stringify(body)
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.message || 'Transmission settings request failed');
  return data;
}

function txRow(table, values) {
  const row = table.insertRow();
  for (const value of values) row.insertCell().textContent = value;
  return row;
}

function txButton(parent, text, action) {
  const button = document.createElement('button');
  button.type = 'button';
  button.textContent = text;
  button.onclick = action;
  parent.append(button);
}

function txActions(row) {
  const actions = document.createElement('div');
  actions.className = 'actions';
  row.insertCell().append(actions);
  return actions;
}

function txPolicy(settings, id) {
  return settings.connections[id] || {enabled: false, spacingMs: 1000};
}

async function refreshTransmission() {
  const revision = ++txLoadRevision;
  try {
    const [settings, response] = await Promise.all([txApi(''), fetch('/manage/status')]);
    if (!response.ok) throw new Error('Could not load connections');
    const sources = (await response.json()).sources.map(item => item.config);
    if (revision !== txLoadRevision) return;
    txSources = sources;
    tx('tx-policies').replaceChildren();
    for (const source of txSources) {
      const policy = txPolicy(settings, source.id);
      const row = txRow(tx('tx-policies'), [source.label, policy.enabled ? 'Yes' : 'No', policy.spacingMs]);
      const actions = txActions(row);
      txButton(actions, policy.enabled ? 'Disable' : 'Enable',
        () => openTxDialog('connection', source, policy));
      txButton(actions, 'Edit spacing', () => openTxDialog('spacing', source, policy));
    }
    if (!txSources.length) {
      txRow(tx('tx-policies'), ['No communication connections configured']);
    }
    tx('tx-clients').replaceChildren();
    for (const client of settings.clients) {
      const row = txRow(tx('tx-clients'), [client.name, client.enabled ? 'Yes' : 'No']);
      const actions = txActions(row);
      txButton(actions, 'Rotate token', () => openTxDialog('rotate', client));
      txButton(actions, 'Edit', () => openTxDialog('name', client));
      txButton(actions, client.enabled ? 'Disable' : 'Enable', () => openTxDialog('enabled', client));
      txButton(actions, 'Set allowed connections', () => openTxDialog('permissions', client));
    }
    if (!settings.clients.length) txRow(tx('tx-clients'), ['No transmitting clients configured']);
  } catch (error) {
    if (revision === txLoadRevision) tx('tx-feedback').textContent = error.message;
  }
}

function openTxDialog(mode, item, policy) {
  txAction = {mode, item, policy};
  const titles = {
    new: 'New Client', name: 'Edit client name', permissions: 'Set allowed connections',
    spacing: 'Edit transmit spacing', rotate: 'Rotate client token',
    connection: (policy?.enabled ? 'Disable' : 'Enable') + ' transmission',
    enabled: (item?.enabled ? 'Disable' : 'Enable') + ' client'
  };
  tx('tx-action-title').textContent = titles[mode];
  tx('tx-action-error').textContent = '';
  tx('tx-action-message').hidden = !['connection', 'enabled', 'rotate'].includes(mode);
  tx('tx-action-message').textContent = mode === 'rotate'
    ? 'Rotate the token for ' + item.name + '? The current token will stop working.'
    : titles[mode] + ' for ' + (item?.label || item?.name || '') + '?';
  for (const [field, show] of [
    ['tx-name-field', mode === 'new' || mode === 'name'],
    ['tx-enabled-field', mode === 'new'],
    ['tx-permissions', mode === 'new' || mode === 'permissions'],
    ['tx-spacing-field', mode === 'spacing']
  ]) {
    tx(field).hidden = !show;
    tx(field).querySelectorAll('input').forEach(input => { input.disabled = !show; });
  }
  tx('tx-client-name').value = item?.name || '';
  tx('tx-client-enabled').checked = item?.enabled ?? true;
  tx('tx-spacing-value').value = policy?.spacingMs ?? 1000;
  const permissions = tx('tx-permissions');
  permissions.querySelectorAll('label').forEach(label => label.remove());
  const known = new Set(txSources.map(source => source.id));
  const choices = [...txSources, ...(item?.connections || [])
    .filter(id => !known.has(id)).map(id => ({id, label: 'Unavailable connection (' + id + ')'}))];
  for (const source of choices) {
    const label = document.createElement('label');
    label.className = 'checkbox-label';
    const input = document.createElement('input');
    input.type = 'checkbox';
    input.value = source.id;
    input.checked = item?.connections?.includes(source.id) || false;
    input.disabled = mode !== 'new' && mode !== 'permissions';
    label.append(input, document.createTextNode(source.label));
    permissions.append(label);
  }
  tx('tx-action-dialog').showModal();
}

function showTransmitToken(token) {
  tx('tx-token').value = token;
  tx('tx-token-dialog').showModal();
  tx('tx-token').select();
}

async function saveTxAction() {
  const {mode, item, policy} = txAction;
  const permissions = () => [...tx('tx-permissions').querySelectorAll('input:checked')].map(input => input.value);
  if (mode === 'new') return txApi('/clients', 'POST', {
    name: tx('tx-client-name').value, enabled: tx('tx-client-enabled').checked, connections: permissions()
  });
  const latest = await txApi('');
  if (mode === 'connection' || mode === 'spacing') {
    const current = txPolicy(latest, item.id);
    await txApi('/connections/' + item.id, 'PUT', {
      enabled: mode === 'connection' ? !policy.enabled : current.enabled,
      spacingMs: mode === 'spacing' ? tx('tx-spacing-value').valueAsNumber : current.spacingMs
    });
    return {};
  }
  const client = latest.clients.find(client => client.id === item.id);
  if (!client) throw new Error('Client is no longer available');
  const body = {name: client.name, enabled: client.enabled, connections: client.connections};
  if (mode === 'name') body.name = tx('tx-client-name').value;
  if (mode === 'enabled') body.enabled = !item.enabled;
  if (mode === 'permissions') body.connections = permissions();
  return txApi('/clients/' + item.id + (mode === 'rotate' ? '/rotate' : ''),
    mode === 'rotate' ? 'POST' : 'PUT', body);
}

tx('tx-action-form').onsubmit = async event => {
  event.preventDefault();
  if (txSaving) return;
  txSaving = true;
  tx('tx-action-ok').disabled = true;
  tx('tx-action-cancel').disabled = true;
  try {
    const result = await saveTxAction();
    tx('tx-action-dialog').close();
    tx('tx-feedback').textContent = 'Transmission settings updated';
    if (result.token) showTransmitToken(result.token);
    await refreshTransmission();
  } catch (error) {
    tx('tx-action-error').textContent = error.message;
  } finally {
    txSaving = false;
    tx('tx-action-ok').disabled = false;
    tx('tx-action-cancel').disabled = false;
  }
};
tx('tx-action-cancel').onclick = () => tx('tx-action-dialog').close();
tx('tx-action-dialog').addEventListener('cancel', event => { if (txSaving) event.preventDefault(); });
tx('tx-token-dialog').addEventListener('close', () => { tx('tx-token').value = ''; });
tx('tx-new-client').onclick = () => openTxDialog('new');
window.addEventListener('hashchange', () => {
  if (location.hash === '#transmission-page') refreshTransmission();
});
refreshTransmission();
