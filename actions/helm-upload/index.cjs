'use strict';

const { openAsBlob, statSync } = require('node:fs');
const { basename } = require('node:path');
const { HOST, OWNER, readAuth } = require('../shared.cjs');

function destination(server, host, owner) {
  if (!OWNER.test(owner) || !HOST.test(host)) return null;
  // URL normalization would silently drop empty userinfo, query or fragment delimiters.
  if (!/^https:\/\/[^/@?#\\\s]+(?:\/[^?#\\\s]*)?$/i.test(server)) return null;
  const url = URL.parse(server);
  const registry = URL.parse(`https://${host}`);
  if (!url || url.host !== registry?.host) return null;

  const base = url.pathname.replace(/\/+$/, '');
  url.pathname = `${base}/api/packages/${encodeURIComponent(owner)}/helm/api/charts`;
  return url;
}

function fail(message) {
  console.error(`Chart upload failed: ${message}`);
  process.exitCode = 1;
}

async function main() {
  const { DOCKER_CONFIG, REGISTRY_HOST, REGISTRY_OWNER, GITHUB_SERVER_URL, INPUT_CHART } = process.env;
  const owner = process.env.INPUT_OWNER || REGISTRY_OWNER;
  if (!DOCKER_CONFIG || !REGISTRY_HOST || !owner) {
    return fail('Run the configure action before publishing charts');
  }
  const url = destination(GITHUB_SERVER_URL, REGISTRY_HOST, owner);
  if (!url) return fail('Expected an HTTPS Forgejo URL matching the registry and a valid owner');
  if (!INPUT_CHART || !statSync(INPUT_CHART, { throwIfNoEntry: false })?.isFile()) {
    return fail('Expected a chart archive file');
  }

  const auth = readAuth(DOCKER_CONFIG, REGISTRY_HOST);
  if (!auth) return fail('Invalid registry credentials');
  const body = new FormData();
  body.set('chart', await openAsBlob(INPUT_CHART), basename(INPUT_CHART));
  const response = await fetch(url, {
    method: 'POST',
    headers: { Authorization: `Basic ${auth}` },
    body,
    redirect: 'manual',
    signal: AbortSignal.timeout(60_000),
  });
  await response.body?.cancel();
  if (!response.ok) return fail(`HTTP ${response.status}`);
  console.log('Published Helm chart');
}

main().catch(() => fail('Unable to prepare or send request'));
