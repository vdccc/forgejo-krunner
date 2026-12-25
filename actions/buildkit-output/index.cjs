'use strict';

const { spawn } = require('node:child_process');
const { mkdirSync } = require('node:fs');
const { basename, dirname } = require('node:path');

const BUILDKIT_ADDRESS_PATTERN = /^tcp:\/\/[^/\s]+:\d+$/;
const BUILD_ARG_NAME_PATTERN = /^[A-Za-z_][A-Za-z0-9_.-]*$/;

function input(name) {
  return (process.env[`INPUT_${name.toUpperCase()}`] || '').trim();
}

function validatePath(value, name) {
  if (!value || /[\0\r\n]/.test(value)) {
    throw new Error(`${name} must be a non-empty path`);
  }
  return value;
}

function parseBuildArgs(raw) {
  const text = raw.trim();
  if (!text) {
    return [];
  }
  if (text.startsWith('{')) {
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new Error('build_args JSON must be an object');
    }
    return Object.entries(parsed).map(([name, value]) => {
      if (typeof value === 'object' && value !== null) {
        throw new Error(`Build argument ${JSON.stringify(name)} must be a scalar`);
      }
      return validateBuildArg(name, String(value));
    });
  }
  return text.split(/\r?\n/).flatMap(line => {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) {
      return [];
    }
    const equals = trimmed.indexOf('=');
    if (equals <= 0) {
      throw new Error(`Expected KEY=VALUE build argument, got ${JSON.stringify(line)}`);
    }
    return [validateBuildArg(trimmed.slice(0, equals).trim(), trimmed.slice(equals + 1))];
  });
}

function validateBuildArg(name, value) {
  if (!BUILD_ARG_NAME_PATTERN.test(name) || /[\0\r\n]/.test(value)) {
    throw new Error(`Invalid build argument ${JSON.stringify(name)}`);
  }
  return [name, value];
}

function buildkitConfig() {
  const address = (process.env.BUILDKIT_HOST || '').trim();
  const tlsDir = (process.env.BUILDKIT_TLS_DIR || '').trim() || '/etc/buildkit';
  if (!BUILDKIT_ADDRESS_PATTERN.test(address)) {
    throw new Error('BUILDKIT_HOST is missing; run the configure action or attach this RunnerPool to a ready BuildKitPool');
  }
  if (/[\r\n]/.test(tlsDir)) {
    throw new Error('Invalid BuildKit TLS directory');
  }
  return { address, tlsDir };
}

function runBuildctl(args) {
  return new Promise((resolve, reject) => {
    const child = spawn('buildctl', args, { stdio: 'inherit' });
    child.on('error', reject);
    child.on('close', (code, signal) => {
      if (code === 0) {
        resolve();
      } else if (signal) {
        reject(new Error(`buildctl terminated by ${signal}`));
      } else {
        reject(new Error(`buildctl exited with status ${code}`));
      }
    });
  });
}

async function main() {
  const dockerfile = validatePath(input('dockerfile') || 'Dockerfile', 'dockerfile');
  const context = validatePath(input('context') || '.', 'context');
  const output = validatePath(input('output'), 'output');
  const target = input('target');
  const buildArgs = parseBuildArgs(input('build_args'));
  const kit = buildkitConfig();
  mkdirSync(output, { recursive: true });

  await runBuildctl(['--addr', kit.address, '--tlsdir', kit.tlsDir, 'debug', 'workers']);
  const args = [
    '--addr', kit.address,
    '--tlsdir', kit.tlsDir,
    'build',
    '--progress=plain',
    '--frontend', 'dockerfile.v0',
    '--local', `context=${context}`,
    '--local', `dockerfile=${dirname(dockerfile)}`,
    '--opt', `filename=${basename(dockerfile)}`,
    '--output', `type=local,dest=${output}`,
  ];
  if (target) {
    args.push('--opt', `target=${target}`);
  }
  for (const [name, value] of buildArgs) {
    args.push('--opt', `build-arg:${name}=${value}`);
  }
  console.log(`Building ${dockerfile} into ${output}`);
  await runBuildctl(args);
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
