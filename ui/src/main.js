const recordings = document.querySelector('#recordings');
const status = document.querySelector('#status');
const uploadButton = document.querySelector('#upload');
const testButton = document.querySelector('#test');
const testStatus = document.querySelector('#test-status');
const destinationInput = document.querySelector('#destination');
const credentialForm = document.querySelector('#credential-form');
const credentialReference = document.querySelector('#credential-reference');
const credentialSecret = document.querySelector('#credential-secret');
const credentialStatus = document.querySelector('#credential-status');

function invoke(command, args) {
  return window.__TAURI__.core.invoke(command, args);
}

// Omitting `roots` scans the platform's default Zoom folder.
function discoveryConfig() {
  return { stability_seconds: 15, max_depth: 5 };
}

function parseDestination() {
  const text = destinationInput.value.trim();
  if (text === '') {
    throw new Error('Enter the destination JSON first.');
  }
  try {
    return JSON.parse(text);
  } catch (error) {
    throw new Error(`The destination is not valid JSON (${error.message}).`);
  }
}

function selectedPaths() {
  return [...document.querySelectorAll('.asset-select:checked')].map(
    (selector) => selector.dataset.path,
  );
}

function updateButtons() {
  const hasDestination = destinationInput.value.trim() !== '';
  uploadButton.disabled = selectedPaths().length === 0 || !hasDestination;
  testButton.disabled = !hasDestination;
}

function render(meetings) {
  recordings.replaceChildren();
  if (!meetings.length) {
    const empty = document.createElement('li');
    empty.className = 'meeting';
    empty.textContent = 'No recordings found.';
    recordings.append(empty);
    updateButtons();
    return;
  }

  for (const meeting of meetings) {
    const item = document.createElement('li');
    item.className = 'meeting';
    const heading = document.createElement('h3');
    heading.textContent = meeting.topic;
    const metadata = document.createElement('p');
    metadata.textContent = `Meeting: ${meeting.meeting_id ?? 'Unknown'}`;
    item.append(heading, metadata);

    for (const asset of meeting.assets) {
      const row = document.createElement('div');
      row.className = 'asset';
      const selector = document.createElement('input');
      selector.type = 'checkbox';
      selector.className = 'asset-select';
      selector.dataset.path = asset.path;
      selector.checked = asset.ready;
      selector.disabled = !asset.ready;
      selector.setAttribute('aria-label', `Select ${asset.file_name}`);

      const name = document.createElement('label');
      name.textContent = asset.file_name;
      const state = document.createElement('span');
      state.className = asset.ready ? 'ready' : 'pending';
      state.textContent = asset.ready ? 'Ready' : 'Waiting';

      row.append(selector, name, state);
      item.append(row);
      selector.addEventListener('change', updateButtons);
    }

    recordings.append(item);
  }

  updateButtons();
}

destinationInput.addEventListener('input', updateButtons);

document.querySelector('#scan').addEventListener('click', async () => {
  status.textContent = 'Scanning…';
  try {
    const result = await invoke('scan_recordings', { config: discoveryConfig() });
    render(result ?? []);
    status.textContent = 'Scan complete.';
  } catch (error) {
    status.textContent = `Scan failed: ${error}`;
  }
});

uploadButton.addEventListener('click', async () => {
  const selected = selectedPaths();
  uploadButton.disabled = true;
  try {
    const destination = parseDestination();
    status.textContent = 'Uploading…';
    const report = await invoke('upload_recordings', {
      request: { discovery: discoveryConfig(), destination, selected },
    });
    status.textContent = `Verified ${report.verified}; manifested ${report.manifested}; unresolved failed jobs ${report.failed_jobs ?? 0}.`;
  } catch (error) {
    status.textContent = `Upload failed: ${error.message ?? error}`;
  } finally {
    updateButtons();
  }
});

testButton.addEventListener('click', async () => {
  testButton.disabled = true;
  try {
    const destination = parseDestination();
    testStatus.textContent = 'Testing…';
    const report = await invoke('test_destination', { destination });
    testStatus.textContent = report.ok
      ? `Connection works: ${report.message}`
      : `Connection failed: ${report.message}`;
  } catch (error) {
    testStatus.textContent = `Connection failed: ${error.message ?? error}`;
  } finally {
    updateButtons();
  }
});

function currentReference() {
  const reference = credentialReference.value.trim();
  if (reference === '') {
    throw new Error('Enter a reference such as ZoomLocalUploader/archive/secret_access_key.');
  }
  return reference;
}

credentialForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  try {
    const reference = currentReference();
    if (credentialSecret.value === '') {
      throw new Error('Enter the secret to store.');
    }
    await invoke('store_credential', {
      reference,
      password: credentialSecret.value,
    });
    // The secret is not kept in the page once it is in the keychain.
    credentialSecret.value = '';
    credentialStatus.textContent = `Stored ${reference}.`;
  } catch (error) {
    credentialStatus.textContent = `Could not store the secret: ${error.message ?? error}`;
  }
});

document.querySelector('#credential-check').addEventListener('click', async () => {
  try {
    const reference = currentReference();
    const exists = await invoke('credential_exists', { reference });
    credentialStatus.textContent = exists
      ? `${reference} is stored.`
      : `${reference} is not stored.`;
  } catch (error) {
    credentialStatus.textContent = `Could not check the secret: ${error.message ?? error}`;
  }
});

document.querySelector('#credential-delete').addEventListener('click', async () => {
  try {
    const reference = currentReference();
    await invoke('delete_credential', { reference });
    credentialStatus.textContent = `Deleted ${reference}.`;
  } catch (error) {
    credentialStatus.textContent = `Could not delete the secret: ${error.message ?? error}`;
  }
});

updateButtons();
