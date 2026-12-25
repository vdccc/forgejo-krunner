const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');

const images = ['registry.test/team/bot', 'registry.test/team/shell'];
const sha = 'a'.repeat(40);
const digest = `sha256:${'b'.repeat(64)}`;
const executable = `#!${process.execPath}
const fs = require('node:fs');
const path = require('node:path');
const bin = path.basename(process.argv[1]);
const args = process.argv.slice(2);
fs.appendFileSync(process.env.COMMANDS, JSON.stringify([bin, ...args]) + '\\n');
if (bin === 'buildctl' && process.env.META) {
  const dir = process.env.DOCKER_CONFIG;
  let config = null;
  if (dir) {
    try { config = fs.readFileSync(path.join(dir, 'config.json'), 'utf8'); } catch (error) {}
  }
  const metaIndex = args.indexOf('--metadata-file');
  const metadata = metaIndex >= 0 ? args[metaIndex + 1] : null;
  fs.appendFileSync(process.env.META, JSON.stringify({ dockerConfig: dir || null, config, metadata }) + '\\n');
}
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
if (bin === 'buildctl') {
  const metaIndex = args.indexOf('--metadata-file');
  if (metaIndex >= 0) fs.writeFileSync(args[metaIndex + 1], JSON.stringify({ 'containerimage.digest': '${digest}' }));
}
`;

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), 'kolibri-release-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const command of ['buildctl', 'git', 'crane', 'curl']) {
    const path = join(dir, command);
    writeFileSync(path, executable);
    chmodSync(path, 0o700);
  }
  const log = join(dir, 'commands');
  const envFile = join(dir, 'env');
  const output = join(dir, 'output');
  const meta = join(dir, 'meta');
  for (const path of [log, envFile, output, meta]) writeFileSync(path, '');
  const env = {
    PATH: `${dir}:${process.env.PATH}`,
    COMMANDS: log,
    META: meta,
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
    dir,
    run: (action, overrides = {}) => spawnSync(process.execPath, [join(__dirname, action, 'index.cjs')], {
      env: { ...env, ...overrides }, encoding: 'utf8',
    }),
    commands: () => {
      const contents = readFileSync(log, 'utf8').trim();
      return contents ? contents.split('\n').map(JSON.parse) : [];
    },
    meta: () => {
      const contents = readFileSync(meta, 'utf8').trim();
      return contents ? contents.split('\n').map(JSON.parse) : [];
    },
    env: () => readFileSync(envFile, 'utf8'),
    output: () => readFileSync(output, 'utf8'),
  };
}

function expectedOutput(names) {
  const digests = Object.fromEntries(names.map(name => [name, digest]));
  const refs = Object.fromEntries(names.map(name => [name, `${name}@${digest}`]));
  return `images=${JSON.stringify(names)}\ndigests=${JSON.stringify(digests)}\nrefs=${JSON.stringify(refs)}\n`;
}

function stripMetadata(args) {
  const index = args.indexOf('--metadata-file');
  assert.notEqual(index, -1, 'missing --metadata-file');
  assert.match(args[index + 1], /metadata-\d+\.json$/);
  return [...args.slice(0, index), ...args.slice(index + 2)];
}

function envMap(text) {
  return Object.fromEntries(text.trim().split('\n').map(line => {
    const index = line.indexOf('=');
    return [line.slice(0, index), line.slice(index + 1)];
  }));
}

test('configure verifies BuildKit and exports BuildKit and registry environment', t => {
  const f = fixture(t);
  const result = f.run('configure', {
    INPUT_ADDRESS: '',
    INPUT_TLS_DIR: '',
    INPUT_REGISTRY: '',
    INPUT_USERNAME: 'Robot',
    INPUT_TOKEN: 's3cret',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands(), [
    ['buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/etc/buildkit', 'debug', 'workers'],
  ]);
  const env = envMap(f.env());
  assert.equal(env.BUILDKIT_HOST, 'tcp://buildkit.test:1234');
  assert.equal(env.BUILDKIT_TLS_DIR, '/etc/buildkit');
  assert.equal(env.REGISTRY_HOST, 'forgejo.test');
  assert.equal(env.REGISTRY_OWNER, 'robot');
  assert.equal(env.REGISTRY, 'forgejo.test/robot');
  assert.match(env.DOCKER_CONFIG, /krunner-registry-/);
  const config = JSON.parse(readFileSync(join(env.DOCKER_CONFIG, 'config.json'), 'utf8'));
  assert.deepEqual(config, {
    auths: { 'forgejo.test': { auth: Buffer.from('Robot:s3cret').toString('base64') } },
  });
  const outputs = envMap(f.output());
  assert.equal(outputs.buildkit_host, 'tcp://buildkit.test:1234');
  assert.equal(outputs.buildkit_tls_dir, '/etc/buildkit');
  assert.equal(outputs.registry, 'forgejo.test/robot');
  assert.equal(outputs.docker_config, env.DOCKER_CONFIG);
  rmSync(env.DOCKER_CONFIG, { recursive: true, force: true });
});

test('configure accepts an explicit address, TLS directory and registry host', t => {
  const f = fixture(t);
  const result = f.run('configure', {
    INPUT_ADDRESS: 'tcp://other.test:9999',
    INPUT_TLS_DIR: '/custom/tls',
    INPUT_REGISTRY: 'registry.other.test',
    INPUT_USERNAME: 'bot',
    INPUT_TOKEN: 'token',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands(), [
    ['buildctl', '--addr', 'tcp://other.test:9999', '--tlsdir', '/custom/tls', 'debug', 'workers'],
  ]);
  const env = envMap(f.env());
  assert.equal(env.REGISTRY, 'registry.other.test/bot');
  assert.equal(env.REGISTRY_HOST, 'registry.other.test');
  rmSync(env.DOCKER_CONFIG, { recursive: true, force: true });
});

test('configure rejects missing BuildKit, missing credentials and failed workers', t => {
  const missingAddress = fixture(t);
  const badAddress = missingAddress.run('configure', {
    BUILDKIT_HOST: '', INPUT_ADDRESS: '', INPUT_USERNAME: 'robot', INPUT_TOKEN: 's3cret',
  });
  assert.notEqual(badAddress.status, 0);
  assert.match(badAddress.stderr, /BuildKit/);
  assert.equal(missingAddress.env(), '');

  const missingToken = fixture(t);
  const noToken = missingToken.run('configure', { INPUT_USERNAME: 'robot', INPUT_TOKEN: '' });
  assert.notEqual(noToken.status, 0);
  assert.match(noToken.stderr, /token/);
  assert.deepEqual(missingToken.commands(), []);

  const failedWorker = fixture(t);
  const failed = failedWorker.run('configure', {
    FAIL: 'debug', INPUT_USERNAME: 'robot', INPUT_TOKEN: 's3cret',
  });
  assert.notEqual(failed.status, 0);
  assert.equal(failedWorker.env(), '');
});

test('single image uses defaults, injected BuildKit, and temporary registry auth', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', {
    INPUT_BUILDS: '',
    INPUT_IMAGE: 'registry.test/team/app',
    INPUT_TAG: '',
    INPUT_BUILD_ARGS: `GIT_SHA=${sha}\nVALUE=a=b\n# ignored\nEMPTY=\n`,
    INPUT_REGISTRY_USERNAME: 'robot',
    INPUT_REGISTRY_TOKEN: 's3cret',
    BUILDKIT_TLS_DIR: '',
  });
  assert.equal(result.status, 0, result.stderr);
  const commands = f.commands();
  assert.equal(commands.length, 2);
  assert.deepEqual(commands[0], [
    'buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/etc/buildkit', 'debug', 'workers',
  ]);
  assert.deepEqual(stripMetadata(commands[1]), [
    'buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/etc/buildkit',
    'build', '--progress=plain', '--frontend', 'dockerfile.v0',
    '--local', 'context=.', '--local', 'dockerfile=.', '--opt', 'filename=Dockerfile',
    '--output', `type=image,name=registry.test/team/app:${sha},push=true`,
    '--opt', `build-arg:GIT_SHA=${sha}`, '--opt', 'build-arg:VALUE=a=b', '--opt', 'build-arg:EMPTY=',
  ]);
  assert.equal(f.output(), expectedOutput(['registry.test/team/app']));

  const expected = {
    auths: { 'registry.test': { auth: Buffer.from('robot:s3cret').toString('base64') } },
  };
  const entries = f.meta();
  assert.equal(entries.length, 2);
  assert.equal(entries[0].metadata, null);
  assert.ok(entries[1].metadata);
  for (const entry of entries) {
    assert.ok(entry.dockerConfig);
    assert.deepEqual(JSON.parse(entry.config), expected);
    assert.equal(existsSync(entry.dockerConfig), false);
  }
  assert.equal(existsSync(entries[1].metadata), false);
});

test('single image accepts Dockerfile, context, target, tag, and JSON build args', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', {
    INPUT_BUILDS: '',
    INPUT_IMAGE: 'registry.test/team/app',
    INPUT_DOCKERFILE: 'deploy/app.Dockerfile',
    INPUT_CONTEXT: 'src',
    INPUT_TARGET: 'runtime',
    INPUT_TAG: 'v1.2.3',
    INPUT_BUILD_ARGS: JSON.stringify({ VERSION: '1.2.3', DEBUG: false }),
  });
  assert.equal(result.status, 0, result.stderr);
  const build = stripMetadata(f.commands()[1]);
  assert.deepEqual(build, [
    'buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/tls',
    'build', '--progress=plain', '--frontend', 'dockerfile.v0',
    '--local', 'context=src', '--local', 'dockerfile=deploy', '--opt', 'filename=app.Dockerfile',
    '--output', 'type=image,name=registry.test/team/app:v1.2.3,push=true',
    '--opt', 'target=runtime', '--opt', 'build-arg:VERSION=1.2.3', '--opt', 'build-arg:DEBUG=false',
  ]);
  assert.equal(f.output(), expectedOutput(['registry.test/team/app']));
  assert.deepEqual(f.meta().map(entry => entry.dockerConfig), [null, null]);
  const metadata = f.meta().at(-1).metadata;
  assert.ok(metadata);
  assert.equal(existsSync(metadata), false);
});

test('builds multiple images with Dockerfiles, contexts, targets, and JSON build args', t => {
  const f = fixture(t);
  const result = f.run('build-and-push');
  assert.equal(result.status, 0, result.stderr);
  const commands = f.commands();
  assert.equal(commands.length, 3);
  assert.deepEqual(commands[0], [
    'buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/tls', 'debug', 'workers',
  ]);
  const builds = commands.slice(1).map(stripMetadata);
  const [bot, shell] = images.map(image => builds.find(args =>
    args.includes(`type=image,name=${image}:${sha},push=true`)));
  assert.ok(bot.includes('filename=bot.Dockerfile'));
  assert.ok(shell.includes('target=full'));
  assert.ok(shell.includes('context=shell'));
  for (const [image, args] of [[images[0], bot], [images[1], shell]]) {
    assert.ok(args.includes(`type=image,name=${image}:${sha},push=true`));
    assert.ok(args.includes(`build-arg:GIT_SHA=${sha}`));
  }
  assert.equal(f.output(), expectedOutput(images));
});

test('a failed build does not hand images to promotion', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', { FAIL: 'filename=shell.Dockerfile' });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /team\/shell/);
  assert.equal(f.commands().length, 3);
  assert.equal(f.output(), '');
});

test('build-and-push rejects partial auth and missing BuildKit', t => {
  const partial = fixture(t);
  const partialResult = partial.run('build-and-push', { INPUT_REGISTRY_USERNAME: 'robot' });
  assert.notEqual(partialResult.status, 0);
  assert.match(partialResult.stderr, /registry_token/);
  assert.deepEqual(partial.commands(), []);

  const missing = fixture(t);
  const missingResult = missing.run('build-and-push', {
    INPUT_BUILDS: '',
    INPUT_IMAGE: 'registry.test/team/app',
    BUILDKIT_HOST: '',
  });
  assert.notEqual(missingResult.status, 0);
  assert.match(missingResult.stderr, /BUILDKIT_HOST/);
  assert.deepEqual(missing.commands(), []);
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

test('build-and-push resolves short image names through REGISTRY and configured credentials', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', {
    INPUT_BUILDS: '',
    INPUT_IMAGE: 'app',
    INPUT_DOCKERFILE: 'build/app.Dockerfile',
    REGISTRY: 'registry.test/team',
    DOCKER_CONFIG: '/tmp/configured-docker',
  });
  assert.equal(result.status, 0, result.stderr);
  const build = stripMetadata(f.commands()[1]);
  assert.ok(build.includes(`type=image,name=registry.test/team/app:${sha},push=true`));
  assert.equal(f.output(), expectedOutput(['registry.test/team/app']));
  assert.ok(f.meta().every(entry => entry.dockerConfig === '/tmp/configured-docker'));

  const missing = fixture(t);
  const missingResult = missing.run('build-and-push', {
    INPUT_BUILDS: '', INPUT_IMAGE: 'app', REGISTRY: '',
  });
  assert.notEqual(missingResult.status, 0);
  assert.match(missingResult.stderr, /REGISTRY/);
});

test('promotion resolves short names through REGISTRY', t => {
  const f = fixture(t);
  const result = f.run('promote', {
    REGISTRY: 'registry.test/team',
    INPUT_IMAGES: JSON.stringify(['bot', 'shell']),
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands().slice(-2), [
    ['crane', 'tag', `registry.test/team/bot@${digest}`, 'latest'],
    ['crane', 'tag', `registry.test/team/shell@${digest}`, 'latest'],
  ]);
});

test('buildkit-output builds a Dockerfile into a local directory', t => {
  const f = fixture(t);
  const output = join(f.dir, 'out');
  const result = f.run('buildkit-output', {
    INPUT_DOCKERFILE: 'build/chart.Dockerfile',
    INPUT_CONTEXT: '.',
    INPUT_OUTPUT: output,
    INPUT_TARGET: 'package',
    INPUT_BUILD_ARGS: 'VERSION=1.2.3\nREVISION=abc',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands(), [
    ['buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/tls', 'debug', 'workers'],
    ['buildctl', '--addr', 'tcp://buildkit.test:1234', '--tlsdir', '/tls', 'build', '--progress=plain',
      '--frontend', 'dockerfile.v0', '--local', 'context=.', '--local', 'dockerfile=build',
      '--opt', 'filename=chart.Dockerfile', '--output', `type=local,dest=${output}`,
      '--opt', 'target=package', '--opt', 'build-arg:VERSION=1.2.3', '--opt', 'build-arg:REVISION=abc'],
  ]);
  assert.equal(existsSync(output), true);
});

test('helm-upload posts the chart with configured registry credentials', t => {
  const f = fixture(t);
  const configDir = join(f.dir, 'docker');
  mkdirSync(configDir, { recursive: true });
  const auth = Buffer.from('robot:s3cret').toString('base64');
  writeFileSync(join(configDir, 'config.json'), JSON.stringify({ auths: { 'forgejo.test': { auth } } }));
  const chart = join(f.dir, 'tihod-staging-0.2.7.tgz');
  writeFileSync(chart, 'chart');
  const result = f.run('helm-upload', {
    INPUT_CHART: chart,
    DOCKER_CONFIG: configDir,
    REGISTRY_HOST: 'forgejo.test',
    REGISTRY_OWNER: 'robot',
    GITHUB_SERVER_URL: 'https://forgejo.test',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands(), [
    ['curl', '-fsS', '--header', `Authorization: Basic ${auth}`, '--form', `chart=@${chart}`,
      'https://forgejo.test/api/packages/robot/helm/api/charts'],
  ]);

  const unconfigured = fixture(t);
  const missing = unconfigured.run('helm-upload', { INPUT_CHART: chart });
  assert.notEqual(missing.status, 0);
  assert.match(missing.stderr, /configure/);
  assert.deepEqual(unconfigured.commands(), []);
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
