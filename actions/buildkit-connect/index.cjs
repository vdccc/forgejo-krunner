const { execFileSync } = require('node:child_process');
const { appendFileSync } = require('node:fs');

const address = process.env.INPUT_ADDRESS;
const tlsDir = process.env.INPUT_TLS_DIR || '/etc/buildkit';
if (!address || !/^tcp:\/\/[^/\s]+:\d+$/.test(address) || /[\r\n]/.test(tlsDir)) {
  throw new Error('Expected a tcp://host:port BuildKit address and a TLS directory');
}

execFileSync('buildctl', ['--addr', address, '--tlsdir', tlsDir, 'debug', 'workers'], {
  stdio: 'inherit',
});
appendFileSync(process.env.GITHUB_ENV, `BUILDKIT_HOST=${address}\nBUILDKIT_TLS_DIR=${tlsDir}\n`);
