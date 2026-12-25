'use strict';

const { execFileSync } = require('node:child_process');
const { existsSync, readFileSync } = require('node:fs');
const { join } = require('node:path');

function input(name, fallback = '') {
  const value = process.env[`INPUT_${name.toUpperCase()}`];
  return value === undefined || value === '' ? fallback : value;
}

function main() {
  const chart = input('chart');
  if (!chart || !existsSync(chart)) {
    throw new Error(`Chart archive not found: ${JSON.stringify(chart)}`);
  }
  const directory = process.env.DOCKER_CONFIG;
  const host = process.env.REGISTRY_HOST;
  const owner = input('owner', process.env.REGISTRY_OWNER || '');
  if (!directory || !host || !owner) {
    throw new Error('Run the configure action before publishing charts');
  }
  const config = JSON.parse(readFileSync(join(directory, 'config.json'), 'utf8'));
  const auth = config.auths?.[host]?.auth;
  if (typeof auth !== 'string' || !auth) {
    throw new Error(`No registry credentials for ${host}`);
  }
  const server = (process.env.GITHUB_SERVER_URL || '').trim().replace(/\/+$/, '');
  if (!/^https?:\/\//.test(server)) {
    throw new Error('Expected a Forgejo server URL');
  }
  const url = `${server}/api/packages/${owner}/helm/api/charts`;
  execFileSync('curl', ['-fsS', '--header', `Authorization: Basic ${auth}`, '--form', `chart=@${chart}`, url], {
    stdio: 'inherit',
  });
  console.log(`Published ${chart} to ${url}`);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
