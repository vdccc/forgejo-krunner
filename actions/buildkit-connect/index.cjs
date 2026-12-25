'use strict';

const { execFileSync } = require('node:child_process');
const { appendFileSync } = require('node:fs');

const ADDRESS_PATTERN = /^tcp:\/\/[^/\s]+:\d+$/;

function input(name) {
  return process.env[`INPUT_${name.toUpperCase()}`] || '';
}

function main() {
  const address = input('address') || process.env.BUILDKIT_HOST;
  const tlsDir = input('tls_dir') || '/etc/buildkit';
  if (!address || !ADDRESS_PATTERN.test(address) || /[\r\n]/.test(tlsDir)) {
    throw new Error('Expected a tcp://host:port BuildKit address and a TLS directory');
  }
  execFileSync('buildctl', ['--addr', address, '--tlsdir', tlsDir, 'debug', 'workers'], {
    stdio: 'inherit',
  });
  appendFileSync(process.env.GITHUB_ENV, `BUILDKIT_HOST=${address}\nBUILDKIT_TLS_DIR=${tlsDir}\n`);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
