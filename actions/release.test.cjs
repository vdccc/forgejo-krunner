const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');

const images = ['registry.test/team/bot', 'registry.test/team/shell'];
const sha = 'a'.repeat(40);
const digest = `sha256:${'b'.repeat(64)}`;
const executable = `#!${process.execPath}
const fs = require('node:fs');
const bin = require('node:path').basename(process.argv[1]);
const args = process.argv.slice(2);
fs.appendFileSync(process.env.COMMANDS, JSON.stringify([bin, ...args]) + '\\n');
if (bin === 'git') {
  const publishCheck = fs.readFileSync(process.env.COMMANDS, 'utf8').includes('crane');
  const outdated = process.env.STALE || (publishCheck && process.env.ADVANCED);
  console.log((outdated ? 'old' : process.env.GITHUB_SHA) + '\\trefs/heads/master');
}
if (bin === 'crane' && args[0] === 'digest') {
  if (process.env.MISSING && args[1].includes('/shell:')) process.exit(1);
  console.log('${digest}');
}
if (bin === 'buildctl' && process.env.FAIL && args.join(' ').includes(process.env.FAIL)) process.exit(1);
`;

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), 'kolibri-release-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const command of ['buildctl', 'git', 'crane']) {
    const path = join(dir, command);
    writeFileSync(path, executable);
    chmodSync(path, 0o700);
  }
  const log = join(dir, 'commands');
  const envFile = join(dir, 'env');
  const output = join(dir, 'output');
  for (const path of [log, envFile, output]) writeFileSync(path, '');
  const env = {
    PATH: `${dir}:${process.env.PATH}`,
    COMMANDS: log,
    GITHUB_ENV: envFile,
    GITHUB_OUTPUT: output,
    GITHUB_SERVER_URL: 'https://forgejo.test',
    GITHUB_REPOSITORY: 'team/project',
    GITHUB_REF: 'refs/heads/master',
    GITHUB_SHA: sha,
    INPUT_ADDRESS: 'tcp://buildkit.test:1234',
    INPUT_TLS_DIR: '/tls',
    BUILDKIT_HOST: 'tcp://buildkit.test:1234',
    BUILDKIT_TLS_DIR: '/tls',
    INPUT_BUILDS: JSON.stringify([
      { image: images[0], dockerfile: 'deploy/bot.Dockerfile' },
      { image: images[1], dockerfile: 'deploy/shell.Dockerfile', target: 'full', context: 'shell' },
    ]),
    INPUT_BUILD_ARGS: JSON.stringify({ GIT_SHA: sha }),
    INPUT_TAG: sha,
    INPUT_IMAGES: JSON.stringify(images),
    INPUT_SOURCE_TAG: sha,
    INPUT_TOKEN: 'test-token',
  };
  return {
    run: (action, overrides = {}) => spawnSync(process.execPath, [join(__dirname, action, 'index.cjs')], {
      env: { ...env, ...overrides }, encoding: 'utf8',
    }),
    commands: () => {
      const contents = readFileSync(log, 'utf8').trim();
      return contents ? contents.split('\n').map(JSON.parse) : [];
    },
    env: () => readFileSync(envFile, 'utf8'),
    output: () => readFileSync(output, 'utf8'),
  };
}

test('connect uses the TLS worker check before exposing the connection', t => {
  const f = fixture(t);
  assert.notEqual(f.run('buildkit-connect', { FAIL: 'debug' }).status, 0);
  assert.equal(f.env(), '');
  const result = f.run('buildkit-connect');
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands().at(-1), [
    'buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/tls', 'debug', 'workers',
  ]);
  assert.equal(f.env(), 'BUILDKIT_HOST=tcp://buildkit.test:1234\nBUILDKIT_TLS_DIR=/tls\n');
});

test('build pushes the requested Dockerfiles, context and target under the commit tag', t => {
  const f = fixture(t);
  const result = f.run('build-and-push');
  assert.equal(result.status, 0, result.stderr);
  const commands = f.commands();
  assert.equal(commands.length, 2);
  const [bot, shell] = images.map(image => commands.find(args =>
    args.includes(`type=image,name=${image}:${sha},push=true`)));
  assert.ok(bot.includes('filename=bot.Dockerfile'));
  assert.ok(shell.includes('target=full'));
  assert.ok(shell.includes('context=shell'));
  for (const [image, args] of [[images[0], bot], [images[1], shell]]) {
    assert.ok(args.includes(`type=image,name=${image}:${sha},push=true`));
    assert.ok(args.includes(`build-arg:GIT_SHA=${sha}`));
  }
  assert.equal(f.output(), `images=${JSON.stringify(images)}\n`);
});

test('a failed build does not hand images to promotion', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', { FAIL: 'filename=shell.Dockerfile' });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /team\/shell/);
  assert.equal(f.commands().length, 2);
  assert.equal(f.output(), '');
});

test('promotion preflights every digest, rechecks branch head, and tags by digest', t => {
  const f = fixture(t);
  const result = f.run('promote');
  assert.equal(result.status, 0, result.stderr);
  const commands = f.commands();
  assert.deepEqual(commands.map(([bin, command]) => bin === 'git' ? bin : command), [
    'git', 'digest', 'digest', 'git', 'tag', 'tag',
  ]);
  assert.deepEqual(commands.slice(-2), images.map(image => ['crane', 'tag', `${image}@${digest}`, 'latest']));
  assert.equal(f.output(), 'promoted=true\n');
});

for (const reason of ['STALE', 'ADVANCED', 'MISSING']) {
  test(`promotion leaves tags unchanged when ${reason.toLowerCase()}`, t => {
    const f = fixture(t);
    const result = f.run('promote', { [reason]: '1' });
    assert.equal(result.status, reason === 'MISSING' ? 1 : 0, result.stderr);
    assert.ok(!f.commands().some(([bin, command]) => bin === 'crane' && command === 'tag'));
    assert.equal(f.output(), reason === 'MISSING' ? '' : 'promoted=false\n');
  });
}
