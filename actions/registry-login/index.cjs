'use strict';

const { appendFileSync, mkdtempSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');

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
  const afterScheme = server.replace(/^https?:\/\//, '');
  return afterScheme.split('/')[0];
}

function writeOutput(name, value) {
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${value}\n`);
  }
}

function main() {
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
  const directory = mkdtempSync(join(tmpdir(), 'krunner-registry-'));
  const auth = Buffer.from(`${username}:${token}`).toString('base64');
  writeFileSync(join(directory, 'config.json'), JSON.stringify({ auths: { [host]: { auth } } }), { mode: 0o600 });
  if (process.env.GITHUB_ENV) {
    appendFileSync(process.env.GITHUB_ENV, `DOCKER_CONFIG=${directory}\n`);
  }
  const registry = `${host}/${owner}`;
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
