'use strict';

const { execFileSync } = require('node:child_process');
const { appendFileSync, mkdtempSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');

const ADDRESS_PATTERN = /^tcp:\/\/[^/\s]+:\d+$/;
const HOST_PATTERN = /^[A-Za-z0-9][A-Za-z0-9.-]*(?::\d+)?$/;
const OWNER_PATTERN = /^[a-z0-9][a-z0-9._-]*$/;

function input(name) {
  return (process.env[`INPUT_${name.toUpperCase()}`] || '').trim();
}

function required(name) {
  const value = input(name);
  if (!value) throw new Error(`Set ${name}`);
  return value;
}

function serverHost() {
  const server = (process.env.GITHUB_SERVER_URL || '').trim();
  return server.replace(/^https?:\/\//, '').replace(/\/+$/, '').split('/')[0];
}

function writeOutput(name, value) {
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${value}\n`);
  }
}

function main() {
  const address = (input('address') || (process.env.BUILDKIT_HOST || '').trim());
  const tlsDir = input('tls_dir') || '/etc/buildkit';
  if (!ADDRESS_PATTERN.test(address) || /[\r\n]/.test(tlsDir)) {
    throw new Error('Expected a tcp://host:port BuildKit address and a TLS directory');
  }
  const host = input('registry') || serverHost();
  const username = required('username');
  const token = required('token');
  if (!HOST_PATTERN.test(host)) {
    throw new Error(`Invalid registry host ${JSON.stringify(host)}`);
  }
  const owner = username.toLowerCase();
  if (!OWNER_PATTERN.test(owner)) {
    throw new Error(`Invalid registry username ${JSON.stringify(username)}`);
  }
  execFileSync('buildctl', ['--addr', address, '--tlsdir', tlsDir, 'debug', 'workers'], {
    stdio: 'inherit',
  });

  const registry = `${host}/${owner}`;
  const directory = mkdtempSync(join(tmpdir(), 'krunner-registry-'));
  const auth = Buffer.from(`${username}:${token}`).toString('base64');
  writeFileSync(join(directory, 'config.json'), JSON.stringify({ auths: { [host]: { auth } } }), { mode: 0o600 });

  if (process.env.GITHUB_ENV) {
    appendFileSync(process.env.GITHUB_ENV, [
      `BUILDKIT_HOST=${address}`,
      `BUILDKIT_TLS_DIR=${tlsDir}`,
      `DOCKER_CONFIG=${directory}`,
      `REGISTRY_HOST=${host}`,
      `REGISTRY_OWNER=${owner}`,
      `REGISTRY=${registry}`,
      '',
    ].join('\n'));
  }
  writeOutput('buildkit_host', address);
  writeOutput('buildkit_tls_dir', tlsDir);
  writeOutput('docker_config', directory);
  writeOutput('registry_host', host);
  writeOutput('registry_owner', owner);
  writeOutput('registry', registry);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
