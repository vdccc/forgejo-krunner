'use strict';

const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { mkdtemp, readFile, rm, writeFile } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const { basename, dirname, join } = require('node:path');

const IMAGE_PATTERN = /^[^/,\s@]+(?:\/[^/,\s:@]+)+$/;
const IMAGE_NAME_PATTERN = /^[a-z0-9]+(?:[._-][a-z0-9]+)*$/;
const TAG_PATTERN = /^[\w][\w.-]{0,127}$/;
const BUILD_ARG_NAME_PATTERN = /^[A-Za-z_][A-Za-z0-9_.-]*$/;
const BUILDKIT_ADDRESS_PATTERN = /^tcp:\/\/[^/\s]+:\d+$/;
const DIGEST_PATTERN = /^sha256:[a-f0-9]{64}$/;

function input(name) {
  return process.env[`INPUT_${name.toUpperCase()}`] ?? '';
}

function nonEmptyInput(name, fallback) {
  return input(name).trim() || fallback;
}

function registryForImage(image) {
  const first = image.slice(0, image.indexOf('/'));
  if (first.includes('.') || first.includes(':') || first === 'localhost') {
    return first;
  }
  return 'docker.io';
}

function registryAuthKey(host) {
  if (host === 'docker.io' || host === 'index.docker.io' || host === 'registry-1.docker.io') {
    return 'https://index.docker.io/v1/';
  }
  return host;
}

function normalizeRegistry(value) {
  return value.trim().replace(/^https?:\/\//, '').replace(/\/+$/, '');
}

function validatePath(value, name) {
  if (typeof value !== 'string' || !value || /[\0\r\n]/.test(value)) {
    throw new Error(`${name} must be a non-empty path`);
  }
  return value;
}

function resolveImageName(raw) {
  if (typeof raw !== 'string' || !raw || /[\0\r\n]/.test(raw)) {
    throw new Error(`Expected an image repository without tag, got ${JSON.stringify(raw)}`);
  }
  if (IMAGE_PATTERN.test(raw)) {
    return raw;
  }
  if (IMAGE_NAME_PATTERN.test(raw)) {
    const registry = (process.env.REGISTRY || '').trim().replace(/\/+$/, '');
    if (!registry) {
      throw new Error(`Image ${JSON.stringify(raw)} needs REGISTRY; run the configure action or use a full image name`);
    }
    return `${registry}/${raw}`;
  }
  throw new Error(`Expected an image repository without tag, got ${JSON.stringify(raw)}`);
}

function resolveBuilds() {
  const image = input('image').trim();
  const buildsInput = input('builds').trim();
  if (image && buildsInput) {
    throw new Error('Set either image or builds, not both');
  }

  let builds;
  if (buildsInput) {
    builds = JSON.parse(buildsInput);
    if (!Array.isArray(builds) || builds.length === 0) {
      throw new Error('builds must be a non-empty JSON array');
    }
    builds = builds.map(definition => {
      if (!definition || typeof definition !== 'object' || Array.isArray(definition)) {
        throw new Error('Each builds entry must be an object');
      }
      return {
        image: resolveImageName(definition.image),
        dockerfile: definition.dockerfile ?? 'Dockerfile',
        context: definition.context ?? '.',
        target: definition.target,
      };
    });
  } else if (image) {
    builds = [{
      image: resolveImageName(image),
      dockerfile: nonEmptyInput('dockerfile', 'Dockerfile'),
      context: nonEmptyInput('context', '.'),
      target: input('target').trim() || undefined,
    }];
  } else {
    throw new Error('Set image or builds');
  }

  const seen = new Set();
  for (const build of builds) {
    validatePath(build.dockerfile, `Dockerfile for ${build.image}`);
    validatePath(build.context, `Context for ${build.image}`);
    if (build.target !== undefined && (typeof build.target !== 'string' || /[\0\r\n]/.test(build.target))) {
      throw new Error(`Invalid target for ${build.image}`);
    }
    if (seen.has(build.image)) {
      throw new Error(`Duplicate image ${build.image}`);
    }
    seen.add(build.image);
  }
  return builds;
}

function resolveTag() {
  const tag = input('tag').trim() || (process.env.GITHUB_SHA || '').trim();
  if (!TAG_PATTERN.test(tag)) {
    throw new Error('Expected a valid image tag; set tag or run from a commit');
  }
  return tag;
}

function validateBuildArg(name, value) {
  if (!BUILD_ARG_NAME_PATTERN.test(name) || /[\0\r\n]/.test(value)) {
    throw new Error(`Invalid build argument ${JSON.stringify(name)}`);
  }
  return [name, value];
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

function buildkitConfig() {
  const address = (process.env.BUILDKIT_HOST || '').trim();
  const tlsDir = (process.env.BUILDKIT_TLS_DIR || '').trim() || '/etc/buildkit';
  if (!BUILDKIT_ADDRESS_PATTERN.test(address)) {
    throw new Error('BUILDKIT_HOST is missing; attach this RunnerPool to a ready BuildKitPool');
  }
  if (/[\r\n]/.test(tlsDir)) {
    throw new Error('Invalid BuildKit TLS directory');
  }
  return { address, tlsDir };
}

function runBuildctl(args, env) {
  return new Promise((resolve, reject) => {
    const child = spawn('buildctl', args, { env, stdio: 'inherit' });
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

async function verifyWorker(kit, env) {
  try {
    await runBuildctl(['--addr', kit.address, '--tlsdir', kit.tlsDir, 'debug', 'workers'], env);
  } catch (error) {
    throw new Error(`BuildKit worker check failed: ${error.message}`);
  }
}

function buildArgsFor(kit, build, tag, buildArgs, metadataFile) {
  const args = [
    '--addr', kit.address,
    '--tlsdir', kit.tlsDir,
    'build',
    '--progress=plain',
    '--frontend', 'dockerfile.v0',
    '--local', `context=${build.context}`,
    '--local', `dockerfile=${dirname(build.dockerfile)}`,
    '--opt', `filename=${basename(build.dockerfile)}`,
    '--output', `type=image,name=${build.image}:${tag},push=true`,
    '--metadata-file', metadataFile,
  ];
  if (build.target) {
    args.push('--opt', `target=${build.target}`);
  }
  for (const [name, value] of buildArgs) {
    args.push('--opt', `build-arg:${name}=${value}`);
  }
  return args;
}

async function buildImage(kit, build, tag, buildArgs, env, metadataFile) {
  console.log(`Building ${build.image}:${tag}`);
  try {
    await runBuildctl(buildArgsFor(kit, build, tag, buildArgs, metadataFile), env);
    const metadata = JSON.parse(await readFile(metadataFile, 'utf8'));
    const digest = metadata['containerimage.digest'];
    if (typeof digest !== 'string' || !DIGEST_PATTERN.test(digest)) {
      throw new Error('buildctl did not report a pushed digest');
    }
    return { image: build.image, digest };
  } catch (error) {
    throw new Error(`${build.image}: ${error.message}`);
  }
}

async function createRegistryAuth(builds, baseEnv) {
  const username = input('registry_username');
  const token = input('registry_token');
  if (!username && !token) {
    return { env: baseEnv, cleanup: async () => {} };
  }
  if (!username || !token) {
    throw new Error('Set both registry_username and registry_token, or neither');
  }
  const explicitRegistry = normalizeRegistry(input('registry'));
  const hosts = explicitRegistry
    ? [explicitRegistry]
    : [...new Set(builds.map(build => registryForImage(build.image)))];
  if (hosts.length !== 1) {
    throw new Error(`Registry credentials require one registry host, got ${hosts.join(', ')}`);
  }

  const auth = Buffer.from(`${username}:${token}`).toString('base64');
  const config = JSON.stringify({ auths: { [registryAuthKey(hosts[0])]: { auth } } });
  const directory = await mkdtemp(join(tmpdir(), 'krunner-docker-'));
  try {
    await writeFile(join(directory, 'config.json'), config, { mode: 0o600 });
  } catch (error) {
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
  return {
    env: { ...baseEnv, DOCKER_CONFIG: directory },
    cleanup: () => rm(directory, { recursive: true, force: true }),
  };
}

function writeOutput(name, value) {
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${name}=${value}\n`);
  }
}

async function main() {
  const builds = resolveBuilds();
  const tag = resolveTag();
  const buildArgs = parseBuildArgs(input('build_args'));
  const kit = buildkitConfig();
  const registry = await createRegistryAuth(builds, process.env);
  const workDir = await mkdtemp(join(tmpdir(), 'krunner-build-'));
  try {
    await verifyWorker(kit, registry.env);
    const results = await Promise.allSettled(
      builds.map((build, index) => buildImage(
        kit,
        build,
        tag,
        buildArgs,
        registry.env,
        join(workDir, `metadata-${index}.json`),
      )),
    );
    const failures = results
      .filter(result => result.status === 'rejected')
      .map(result => result.reason.message);
    if (failures.length) {
      throw new Error(failures.join('\n'));
    }
    const completed = results.map(result => result.value);
    const digests = Object.fromEntries(completed.map(({ image, digest }) => [image, digest]));
    const refs = Object.fromEntries(completed.map(({ image, digest }) => [image, `${image}@${digest}`]));
    writeOutput('images', JSON.stringify(completed.map(({ image }) => image)));
    writeOutput('digests', JSON.stringify(digests));
    writeOutput('refs', JSON.stringify(refs));
  } finally {
    await Promise.all([
      registry.cleanup(),
      rm(workDir, { recursive: true, force: true }),
    ]);
  }
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
