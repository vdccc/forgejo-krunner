'use strict';

const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const {
  HOST, OWNER, action, input, writeAuth, writeCommands, writeOutputs, buildkit, verifyWorker,
} = require('../shared.cjs');

function serverHost() {
  try {
    return new URL(process.env.GITHUB_SERVER_URL).host;
  } catch {
    throw new Error('Set registry or a valid GITHUB_SERVER_URL');
  }
}

async function main() {
  const registryOnly = input('registry_only', 'false').toLowerCase();
  if (!['true', 'false'].includes(registryOnly)) throw new Error('registry_only must be true or false');
  const host = input('registry') || serverHost();
  const username = input('username');
  const token = input('token');
  if (!HOST.test(host)) throw new Error('Invalid registry host');
  if (!OWNER.test(username)) throw new Error('Set a valid registry username');
  if (!token) throw new Error('Set token');

  const env = {};
  if (registryOnly === 'false') {
    const kit = buildkit(input('address') || undefined, input('tls_dir', '/etc/buildkit'));
    await verifyWorker(kit, { force: true });
    env.BUILDKIT_HOST = kit.address;
    env.BUILDKIT_TLS_DIR = kit.tlsDir;
    env.KRUNNER_VERIFIED_BUILDKIT = kit.marker;
  }

  const directory = mkdtempSync(join(tmpdir(), 'krunner-registry-'));
  try {
    writeAuth(directory, host, username, token);
    env.DOCKER_CONFIG = directory;
    env.REGISTRY_HOST = host;
    env.REGISTRY_OWNER = username.toLowerCase();
    env.REGISTRY = `${host}/${env.REGISTRY_OWNER}`;
    writeCommands(process.env.GITHUB_ENV, env);
    const outputs = {};
    for (const [name, value] of Object.entries(env)) {
      if (name !== 'KRUNNER_VERIFIED_BUILDKIT') outputs[name.toLowerCase()] = value;
    }
    writeOutputs(outputs);
  } catch (error) {
    rmSync(directory, { recursive: true, force: true });
    throw error;
  }
}

action(main);
