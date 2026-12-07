const recordings = document.querySelector('#recordings');
const status = document.querySelector('#status');
const uploadButton = document.querySelector('#upload');
const destinationInput = document.querySelector('#destination');

function discoveryConfig() {
  return { stability_seconds: 15, max_depth: 5 };
}

destinationInput.addEventListener('input', updateUploadState);

function selectedPaths() {
  return [...document.querySelectorAll('.asset-select:checked')].map(
    (selector) => selector.dataset.path,
  );
}

function updateUploadState() {
  uploadButton.disabled =
    selectedPaths().length === 0 || destinationInput.value.trim() === '';
}

function render(meetings) {
  recordings.replaceChildren();
  if (!meetings.length) {
    const empty = document.createElement('li');
    empty.className = 'meeting';
    empty.textContent = 'No recordings found.';
    recordings.append(empty);
    return;
  }

  for (const meeting of meetings) {
    const item = document.createElement('li');
    item.className = 'meeting';
    const heading = document.createElement('h2');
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
      selector.addEventListener('change', updateUploadState);
    }

    recordings.append(item);
  }

  updateUploadState();
}

document.querySelector('#scan').addEventListener('click', async () => {
  status.textContent = 'Scanning…';
  try {
    const result = await window.__TAURI__.core.invoke('scan_recordings', {
      config: discoveryConfig(),
    });
    render(result ?? []);
    status.textContent = 'Scan complete.';
  } catch (error) {
    status.textContent = `Scan failed: ${error}`;
  }
});

uploadButton.addEventListener('click', async () => {
  const selected = selectedPaths();
  status.textContent = 'Uploading…';
  uploadButton.disabled = true;
  try {
    const destination = JSON.parse(destinationInput.value);
    const report = await window.__TAURI__.core.invoke('upload_recordings', {
      request: {
        discovery: discoveryConfig(),
        destination,
        selected,
      },
    });
    status.textContent = `Verified ${report.verified}; manifested ${report.manifested}; failed ${report.failed}.`;
  } catch (error) {
    status.textContent = `Upload failed: ${error}`;
  } finally {
    updateUploadState();
  }
});
