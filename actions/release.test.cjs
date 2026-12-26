const assert = require('node:assert/strict');
const { execFile, execFileSync, spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const {
  chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync,
} = require('node:fs');
const { createServer } = require('node:https');
const { once } = require('node:events');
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
if (process.env.INPUT_TOKEN || process.env.INPUT_REGISTRY_TOKEN) process.exit(2);
if (bin !== 'git' && process.env.FORGEJO_AUTH_HEADER) process.exit(3);
fs.appendFileSync(process.env.COMMANDS, JSON.stringify([bin, ...args]) + '\\n');
if (bin === 'buildctl' && process.env.META) {
  const dir = process.env.DOCKER_CONFIG;
  let configHash = null;
  if (dir && fs.existsSync(path.join(dir, 'config.json'))) {
    const config = fs.readFileSync(path.join(dir, 'config.json'));
    configHash = require('node:crypto').createHash('sha256').update(config).digest('hex');
  }
  const metaIndex = args.indexOf('--metadata-file');
  const metadata = metaIndex >= 0 ? args[metaIndex + 1] : null;
  const entry = { dockerConfig: dir || null, configHash, metadata };
  fs.appendFileSync(process.env.META, JSON.stringify(entry) + '\\n');
}
if (bin === 'git') {
  if (!process.env.FORGEJO_AUTH_HEADER?.startsWith('Authorization: Basic ')) process.exit(4);
  const publishCheck = fs.readFileSync(process.env.COMMANDS, 'utf8').includes('crane');
  const outdated = process.env.STALE || (publishCheck && process.env.ADVANCED);
  console.log((outdated ? 'old' : process.env.GITHUB_SHA) + '\\trefs/heads/master');
}
if (bin === 'crane' && args[0] === 'digest') {
  if (process.env.MISSING && args[1].includes('/shell:')) process.exit(1);
  console.log('${digest}');
}
if (bin === 'crane' && args[0] === 'tag' && args[1].includes(process.env.FAIL_TAG)) {
  console.error('private registry error');
  process.exit(1);
}
if (bin === 'buildctl' && process.env.FAIL && args.join(' ').includes(process.env.FAIL)) process.exit(1);
if (bin === 'buildctl') {
  const metaIndex = args.indexOf('--metadata-file');
  if (metaIndex >= 0) {
    const digest = process.env.INVALID_DIGEST || '${digest}';
    fs.writeFileSync(args[metaIndex + 1], JSON.stringify({ 'containerimage.digest': digest }));
  }
}
`;

function fixture(t, { remote = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'krunner-release-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const cwd = join(dir, 'consumer');
  mkdirSync(cwd);
  const actions = remote ? join(dir, 'action-cache', 'actions-source', 'actions') : __dirname;
  if (remote) cpSync(__dirname, actions, { recursive: true });

  for (const command of ['buildctl', 'git', 'crane']) {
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
    TMPDIR: dir,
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
    run: (action, overrides = {}) => spawnSync(process.execPath, [join(actions, action, 'index.cjs')], {
      cwd, env: { ...env, ...overrides }, encoding: 'utf8',
    }),
    nextStep: () => writeFileSync(output, ''),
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
  assert.deepEqual(JSON.parse(env.KRUNNER_VERIFIED_BUILDKIT), [env.BUILDKIT_HOST, env.BUILDKIT_TLS_DIR]);
  assert.equal(env.REGISTRY_HOST, 'forgejo.test');
  assert.equal(env.REGISTRY_OWNER, 'robot');
  assert.equal(env.REGISTRY, 'forgejo.test/robot');
  assert.match(env.DOCKER_CONFIG, /krunner-registry-/);
  const config = JSON.parse(readFileSync(join(env.DOCKER_CONFIG, 'config.json'), 'utf8'));
  const expected = Buffer.from('Robot:s3cret').toString('base64');
  assert.ok(config.auths['forgejo.test'].auth === expected, 'wrong registry credentials');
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

test('registry-only configures uploads and branch promotion without a builder', async t => {
  const upload = await uploadFixture(t);
  const f = fixture(t);
  const noBuilder = { BUILDKIT_HOST: '', BUILDKIT_TLS_DIR: '', INPUT_ADDRESS: '', INPUT_TLS_DIR: '' };
  const result = f.run('configure', {
    ...noBuilder, INPUT_REGISTRY_ONLY: 'true', INPUT_USERNAME: 'robot',
    INPUT_TOKEN: 'private-test-token', GITHUB_SERVER_URL: upload.url,
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(f.commands(), []);
  const env = envMap(f.env());
  assert.deepEqual(Object.keys(env).sort(), ['DOCKER_CONFIG', 'REGISTRY', 'REGISTRY_HOST', 'REGISTRY_OWNER']);
  assert.deepEqual(Object.keys(envMap(f.output())).sort(), Object.keys(env).map(key => key.toLowerCase()).sort());
  const published = await upload.run(env);
  assert.equal(published.status, 0, published.stderr);
  assert.ok(upload.requests[0].headers.authorization === `Basic ${upload.auth}`, 'wrong configured auth');

  f.nextStep();
  const promoted = f.run('promote', { ...noBuilder, ...env, INPUT_IMAGES: '["bot"]' });
  assert.equal(promoted.status, 0, promoted.stderr);
  assert.deepEqual(f.commands().at(-1), ['crane', 'tag', `${env.REGISTRY}/bot@${digest}`, 'latest']);
  assert.ok(!f.commands().some(([bin]) => bin === 'buildctl'));
  assert.equal(f.output(), 'promoted=true\n');
});

test('registry_only must be a boolean', t => {
  const f = fixture(t);
  const result = f.run('configure', { INPUT_USERNAME: 'robot', INPUT_REGISTRY_ONLY: 'sometimes' });
  assert.equal(result.status, 1);
  assert.deepEqual(f.commands(), []);
  assert.equal(f.env(), '');
  assert.equal(f.output(), '');
});

test('a copied remote action worktree shares a single worker check across pushes and exports', t => {
  const f = fixture(t, { remote: true });
  const configured = f.run('configure', {
    INPUT_REGISTRY: 'registry.test', INPUT_USERNAME: 'team',
    KRUNNER_VERIFIED_BUILDKIT: JSON.stringify(['tcp://buildkit.test:1234', '/tls']),
  });
  assert.equal(configured.status, 0, configured.stderr);
  const env = envMap(f.env());
  assert.deepEqual(JSON.parse(env.KRUNNER_VERIFIED_BUILDKIT), [env.BUILDKIT_HOST, env.BUILDKIT_TLS_DIR]);
  assert.equal(f.commands().length, 1);
  for (const image of ['bot', 'shell']) {
    f.nextStep();
    const pushed = f.run('build-and-push', { ...env, INPUT_BUILDS: '', INPUT_IMAGE: image });
    assert.equal(pushed.status, 0, pushed.stderr);
    assert.equal(f.output(), expectedOutput([`${env.REGISTRY}/${image}`]));
  }
  const exported = f.run('buildkit-output', { ...env, INPUT_OUTPUT: join(f.dir, 'out') });
  assert.equal(exported.status, 0, exported.stderr);
  assert.deepEqual(f.commands().map(command => command[5]), ['debug', 'build', 'build', 'build']);
  assert.ok(f.meta().slice(1).every(entry => entry.dockerConfig === env.DOCKER_CONFIG));
});

for (const action of ['build-and-push', 'buildkit-output']) {
  test(`${action} checks changed worker tuples and never skips the build`, t => {
    const f = fixture(t);
    const options = { INPUT_OUTPUT: join(f.dir, 'out'), FAIL: 'debug' };
    for (const marker of ['not-json', '["tcp://other:1234","/tls"]', '["tcp://buildkit.test:1234","/other"]']) {
      const failed = f.run(action, { ...options, KRUNNER_VERIFIED_BUILDKIT: marker });
      assert.equal(failed.status, 1);
      assert.match(failed.stderr, /worker check failed/);
    }
    assert.deepEqual(f.commands().map(command => command[5]), ['debug', 'debug', 'debug']);
    const failed = f.run(action, {
      ...options, FAIL: '--frontend',
      KRUNNER_VERIFIED_BUILDKIT: JSON.stringify(['tcp://buildkit.test:1234', '/tls']),
    });
    assert.equal(failed.status, 1);
    assert.equal(f.commands().at(-1)[5], 'build');
    assert.equal(f.output(), '');
  });
}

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
    assert.equal(entry.configHash, createHash('sha256').update(JSON.stringify(expected)).digest('hex'));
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
  const result = f.run('build-and-push', {
    INPUT_SOURCE: 'https://forgejo.test/team/repo', INPUT_REVISION: 'a'.repeat(40),
  });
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
    assert.ok(args.includes('label:org.opencontainers.image.source=https://forgejo.test/team/repo'));
    assert.ok(args.includes(`label:org.opencontainers.image.revision=${'a'.repeat(40)}`));
  }
  assert.equal(f.output(), expectedOutput(images));
});

test('invalid OCI source metadata never reaches the builder or logs', t => {
  const f = fixture(t);
  for (const inputs of [
    { INPUT_SOURCE: 'https://robot:do-not-print@forgejo.test/team/repo' },
    { INPUT_REVISION: 'main' },
  ]) {
    const result = f.run('build-and-push', inputs);
    assert.notEqual(result.status, 0);
    assert.doesNotMatch(result.stdout + result.stderr, /do-not-print/);
  }
  assert.deepEqual(f.commands(), []);
});

test('a failed build does not hand images to promotion', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', { FAIL: 'filename=shell.Dockerfile' });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /team\/shell/);
  assert.equal(f.commands().length, 3);
  assert.equal(f.output(), '');
});

test('an invalid digest fails the whole build and removes direct credentials and metadata', t => {
  const f = fixture(t);
  const result = f.run('build-and-push', {
    INPUT_REGISTRY_USERNAME: 'robot', INPUT_REGISTRY_TOKEN: 'private-test-token',
    INVALID_DIGEST: 'sha256:0123',
  });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /did not report a pushed digest/);
  assert.equal(f.output(), '');
  for (const { dockerConfig, metadata } of f.meta()) {
    assert.equal(existsSync(dockerConfig), false);
    if (metadata) assert.equal(existsSync(metadata), false);
  }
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

test('a partial promotion is a failure, not an atomic publication', t => {
  const f = fixture(t);
  const result = f.run('promote', { FAIL_TAG: '/shell@' });
  assert.equal(result.status, 1);
  assert.deepEqual(f.commands().slice(-2), images.map(image => ['crane', 'tag', `${image}@${digest}`, 'latest']));
  assert.match(result.stderr, /1 of 2 updates confirmed/);
  assert.doesNotMatch(result.stderr, /private registry error/);
  assert.equal(f.output(), '');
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

function uploadTLS(dir) {
  const ca = join(dir, 'ca.pem');
  const caKey = join(dir, 'ca.key');
  const key = join(dir, 'server.key');
  const cert = join(dir, 'server.pem');
  const req = ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-days', '1'];
  execFileSync('openssl', [
    ...req, '-subj', '/CN=Chart test CA', '-keyout', caKey, '-out', ca,
    '-addext', 'basicConstraints=critical,CA:TRUE',
  ], { stdio: 'pipe' });
  execFileSync('openssl', [
    ...req, '-subj', '/CN=localhost', '-keyout', key, '-out', cert,
    '-CA', ca, '-CAkey', caKey, '-addext', 'subjectAltName=IP:127.0.0.1',
    '-addext', 'basicConstraints=critical,CA:FALSE',
  ], { stdio: 'pipe' });
  return { ca, key: readFileSync(key), cert: readFileSync(cert) };
}

async function uploadFixture(t) {
  const { dir } = fixture(t);
  const tls = uploadTLS(dir);
  const requests = [];
  const token = 'private-test-token';
  const auth = Buffer.from(`robot:${token}`).toString('base64');
  const server = createServer({ key: tls.key, cert: tls.cert }, async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    requests.push({ method: req.method, path: req.url, headers: req.headers, body: Buffer.concat(chunks) });
    const route = req.url.split('/')[1];
    if (route === 'disconnect') return res.destroy();
    if (route === '302') res.setHeader('Location', '/redirected');
    res.writeHead(Number(route) || 201);
    res.end(`private response ${token} ${auth}`);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));

  const host = `127.0.0.1:${server.address().port}`;
  const url = `https://${host}`;
  const chart = join(dir, 'sample-0.2.7.tgz');
  writeFileSync(chart, Buffer.from([31, 139, 8, 0, 255, 13, 10]));
  const setAuth = value => writeFileSync(join(dir, 'config.json'), JSON.stringify({
    auths: {
      [host]: { auth: value },
      'other.test': { auth },
      '127.0.0.1': { auth },
    },
  }));
  setAuth(auth);

  function run(overrides = {}) {
    const env = {
      NODE_EXTRA_CA_CERTS: tls.ca,
      INPUT_CHART: chart,
      DOCKER_CONFIG: dir,
      REGISTRY_HOST: host,
      REGISTRY_OWNER: 'robot',
      GITHUB_SERVER_URL: url,
      ...overrides,
    };
    return new Promise(resolve => {
      execFile(process.execPath, [join(__dirname, 'helm-upload/index.cjs')],
        { env, timeout: 10_000 }, (error, stdout, stderr) => {
          resolve({ status: error ? error.code : 0, stdout, stderr });
        });
    }).then(result => {
      const output = result.stdout + result.stderr;
      for (const secret of [token, auth, 'private response', 'Authorization:']) {
        assert.ok(!output.includes(secret), 'upload leaked sensitive output');
      }
      return result;
    });
  }
  return { run, url, requests, auth, chart, dir, setAuth };
}

test('helm-upload sends the configured credentials and binary chart under the installation path', async t => {
  const f = await uploadFixture(t);
  const result = await f.run({ GITHUB_SERVER_URL: `${f.url}/git/forge/`, INPUT_OWNER: 'charts.team' });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^Published /);
  assert.equal(f.requests.length, 1);
  const { method, path, headers, body } = f.requests[0];
  assert.equal(method, 'POST');
  assert.equal(path, '/git/forge/api/packages/charts.team/helm/api/charts');
  assert.ok(headers.authorization === `Basic ${f.auth}`, 'wrong registry credentials');
  const data = await new Response(body, { headers }).formData();
  assert.deepEqual([...data.keys()], ['chart']);
  const chart = data.get('chart');
  assert.equal(chart.name, 'sample-0.2.7.tgz');
  assert.deepEqual(Buffer.from(await chart.arrayBuffer()), readFileSync(f.chart));
});

test('helm-upload does not redirect, retry, or expose server errors and credentials', async t => {
  const f = await uploadFixture(t);
  for (const route of ['302', '401', '500', 'disconnect']) {
    const count = f.requests.length;
    const result = await f.run({ GITHUB_SERVER_URL: `${f.url}/${route}` });
    assert.equal(result.status, 1);
    assert.equal(result.stdout, '');
    const reason = route === 'disconnect' ? 'Unable to prepare or send request' : `HTTP ${route}`;
    assert.equal(result.stderr, `Chart upload failed: ${reason}\n`);
    assert.equal(f.requests.length, count + 1);
    assert.equal(f.requests[count].path, `/${route}/api/packages/robot/helm/api/charts`);
  }
});

test('helm-upload rejects unsafe destinations, invalid credentials and non-files before upload', async t => {
  const f = await uploadFixture(t);
  const missing = await f.run({ DOCKER_CONFIG: '' });
  assert.equal(missing.status, 1);
  assert.match(missing.stderr, /configure/);
  for (const overrides of [
    { GITHUB_SERVER_URL: f.url.replace('https:', 'http:') },
    { GITHUB_SERVER_URL: f.url.replace('://', '://user:private-test-token@') },
    { GITHUB_SERVER_URL: `${f.url}?query` },
    { GITHUB_SERVER_URL: `${f.url}#` },
    { REGISTRY_HOST: 'other.test' },
    { REGISTRY_HOST: '127.0.0.1' },
    { INPUT_OWNER: '..' },
    { INPUT_OWNER: 'team/project' },
    { INPUT_OWNER: '%2e%2e' },
    { INPUT_CHART: f.dir },
    { INPUT_CHART: join(f.dir, 'missing') },
    { NODE_EXTRA_CA_CERTS: '' },
  ]) {
    const result = await f.run(overrides);
    assert.equal(result.status, 1);
    assert.equal(result.stdout, '');
  }
  for (const invalid of [undefined, `${f.auth}!`, Buffer.from('robot:').toString('base64')]) {
    f.setAuth(invalid);
    const result = await f.run();
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Invalid registry credentials/);
  }
  writeFileSync(join(f.dir, 'config.json'), `{"auths":"${f.auth}`);
  const malformed = await f.run();
  assert.equal(malformed.status, 1);
  assert.equal(malformed.stderr, 'Chart upload failed: Unable to prepare or send request\n');
  assert.equal(f.requests.length, 0);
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
