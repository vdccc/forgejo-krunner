'use strict';

const { execFile, spawn } = require('node:child_process');
const { appendFileSync, readFileSync, writeFileSync } = require('node:fs');
const { basename, dirname, join } = require('node:path');
const { promisify } = require('node:util');

const capture = promisify(execFile);
const HOST = /^[a-z0-9][a-z0-9.-]*(?::\d+)?$/i;
const OWNER = /^[a-z0-9][a-z0-9._-]*$/i;
const TAG = /^\w[\w.-]{0,127}$/;
const DIGEST = /^sha256:[a-f0-9]{64}$/;
const IMAGE_PART = /^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*$/;
const CREDENTIALS = /^[^:\s\p{Cc}]+:[^\s\p{Cc}]+$/u;

function input(name, fallback = '') {
  return process.env[`INPUT_${name.toUpperCase()}`]?.trim() || fallback;
}

function parseJSON(raw, name) {
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error(`Invalid JSON in ${name}`);
  }
}

function writeCommands(file, fields) {
  if (!file) return;
  const lines = Object.entries(fields).map(([name, value]) => {
    if (/[\0\r\n]/.test(value)) throw new Error(`Invalid value for ${name}`);
    return `${name}=${value}\n`;
  });
  appendFileSync(file, lines.join(''));
}

function writeOutputs(fields) {
  writeCommands(process.env.GITHUB_OUTPUT, fields);
}

function action(main) {
  main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}

function writeAuth(directory, host, username, token) {
  const credentials = `${username}:${token}`;
  if (!HOST.test(host) || username.includes(':') || !CREDENTIALS.test(credentials)) {
    throw new Error('Invalid registry credentials or host');
  }
  const key = ['docker.io', 'index.docker.io', 'registry-1.docker.io'].includes(host)
    ? 'https://index.docker.io/v1/' : host;
  const auth = Buffer.from(credentials).toString('base64');
  const config = JSON.stringify({ auths: { [key]: { auth } } });
  writeFileSync(join(directory, 'config.json'), config, { mode: 0o600 });
}

function readAuth(directory, host) {
  const config = JSON.parse(readFileSync(join(directory, 'config.json'), 'utf8'));
  const auth = config.auths?.[host]?.auth;
  if (typeof auth !== 'string') return null;
  const decoded = Buffer.from(auth, 'base64').toString('utf8');
  if (Buffer.from(decoded).toString('base64') !== auth) return null;
  return CREDENTIALS.test(decoded) ? auth : null;
}

function resolveImageName(raw) {
  if (typeof raw !== 'string') throw new Error('Expected an image name');
  let image = raw;
  if (IMAGE_PART.test(raw)) {
    const registry = process.env.REGISTRY?.trim().replace(/\/+$/, '');
    if (!registry) throw new Error('Short image names require REGISTRY; run the configure action');
    image = `${registry}/${raw}`;
  }
  const [host, ...parts] = image.split('/');
  if (!HOST.test(host) || !parts.length || parts.some(part => !IMAGE_PART.test(part))) {
    throw new Error('Expected an image repository without tag');
  }
  return image;
}

// Only git needs an authorization header. Never forward action inputs to tools
// or print child_process exceptions (they include the entire command line).
async function run(command, args, extraEnv) {
  const env = { ...process.env, ...extraEnv };
  for (const key of Object.keys(env)) {
    if (key.startsWith('INPUT_')) delete env[key];
  }
  if (command !== 'buildctl') {
    try {
      const { stdout } = await capture(command, args, { env, maxBuffer: 64 * 1024 });
      return stdout.trim();
    } catch {
      throw new Error(`${command} failed`);
    }
  }
  await new Promise((resolve, reject) => {
    const child = spawn(command, args, { env, stdio: 'inherit' });
    child.once('error', () => reject(new Error('Cannot start buildctl')));
    child.once('close', (code, signal) => {
      if (code === 0) return resolve();
      reject(new Error(`buildctl failed (${signal || `exit ${code}`})`));
    });
  });
}

function validatePath(value, name) {
  if (typeof value !== 'string' || !value || /[\0\r\n]/.test(value)) {
    throw new Error(`${name} must be a non-empty path`);
  }
  return value;
}

function buildSpec(definition = {
  dockerfile: input('dockerfile', 'Dockerfile'), context: input('context', '.'), target: input('target'),
}) {
  const dockerfile = validatePath(definition.dockerfile ?? 'Dockerfile', 'dockerfile');
  const context = validatePath(definition.context ?? '.', 'context');
  const { target = '' } = definition;
  if (typeof target !== 'string' || /[\0\r\n]/.test(target)) throw new Error('Invalid build target');
  return { dockerfile, context, target };
}

function buildArgs() {
  const raw = input('build_args');
  const args = [];
  function add(name, value) {
    if (typeof value === 'object' && value !== null) throw new Error('Build arguments must be scalars');
    if (!/^[A-Za-z_][A-Za-z0-9_.-]*$/.test(name) || /[\0\r\n]/.test(value)) {
      throw new Error('Invalid build argument');
    }
    args.push('--opt', `build-arg:${name}=${value}`);
  }

  if (raw.startsWith('{')) {
    for (const [name, value] of Object.entries(parseJSON(raw, 'build_args'))) add(name, value);
  } else if (raw) {
    for (const line of raw.split(/\r?\n/)) {
      const text = line.trim();
      if (!text || text.startsWith('#')) continue;
      const equals = text.indexOf('=');
      if (equals <= 0) throw new Error('Expected KEY=VALUE build argument');
      add(text.slice(0, equals).trim(), text.slice(equals + 1));
    }
  }
  return args;
}

function buildkit(address = process.env.BUILDKIT_HOST?.trim(), tlsDir = process.env.BUILDKIT_TLS_DIR?.trim()) {
  if (!/^tcp:\/\/[^/\s]+:\d+$/.test(address)) {
    throw new Error('Expected a tcp://host:port BuildKit address in BUILDKIT_HOST or configure');
  }
  tlsDir = validatePath(tlsDir || '/etc/buildkit', 'BuildKit TLS directory');
  return { address, tlsDir, marker: JSON.stringify([address, tlsDir]) };
}

function buildctl(kit, args, env) {
  return run('buildctl', ['--addr', kit.address, '--tlsdir', kit.tlsDir, ...args], env);
}

async function verifyWorker(kit, { force = false, env } = {}) {
  if (!force && process.env.KRUNNER_VERIFIED_BUILDKIT === kit.marker) return;
  try {
    await buildctl(kit, ['debug', 'workers'], env);
  } catch (error) {
    throw new Error(`BuildKit worker check failed: ${error.message}`);
  }
}

function dockerfileArgs({ context, dockerfile, target }, output, args) {
  const options = [
    'build', '--progress=plain', '--frontend', 'dockerfile.v0',
    '--local', `context=${context}`,
    '--local', `dockerfile=${dirname(dockerfile)}`,
    '--opt', `filename=${basename(dockerfile)}`,
    '--output', output,
  ];
  if (target) options.push('--opt', `target=${target}`);
  options.push(...args);
  return options;
}

module.exports = {
  HOST, OWNER, TAG, DIGEST, action, input, parseJSON, writeCommands, writeOutputs,
  writeAuth, readAuth, resolveImageName, run, validatePath, buildSpec, buildArgs,
  buildkit, verifyWorker, buildctl, dockerfileArgs,
};
