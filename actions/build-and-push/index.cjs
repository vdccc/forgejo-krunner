'use strict';

const { mkdtempSync, readFileSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const {
  DIGEST, TAG, action, input, parseJSON, writeAuth, writeOutputs, resolveImageName,
  buildSpec, buildArgs, buildkit, verifyWorker, buildctl, dockerfileArgs,
} = require('../shared.cjs');

function resolveBuilds() {
  const image = input('image');
  const raw = input('builds');
  if (image && raw) throw new Error('Set either image or builds, not both');
  if (image) return [{ image: resolveImageName(image), ...buildSpec() }];
  if (!raw) throw new Error('Set image or builds');

  const definitions = parseJSON(raw, 'builds');
  if (!Array.isArray(definitions) || !definitions.length) {
    throw new Error('builds must be a non-empty JSON array');
  }
  const seen = new Set();
  return definitions.map(definition => {
    const name = resolveImageName(definition?.image);
    if (seen.has(name)) throw new Error(`Duplicate image ${name}`);
    seen.add(name);
    return { image: name, ...buildSpec(definition) };
  });
}

function registryForImage({ image }) {
  const first = image.slice(0, image.indexOf('/'));
  return first.includes('.') || first.includes(':') || first === 'localhost' ? first : 'docker.io';
}

function registryAuth(builds, directory) {
  const username = input('registry_username');
  const token = input('registry_token');
  if (!username && !token) return;
  if (!username || !token) {
    throw new Error('Set both registry_username and registry_token, or neither');
  }
  let host = input('registry').replace(/^https?:\/\//, '').replace(/\/+$/, '');
  if (!host) {
    const hosts = new Set(builds.map(registryForImage));
    if (hosts.size !== 1) throw new Error('Registry credentials require one registry host');
    [host] = hosts;
  }
  writeAuth(directory, host, username, token);
  return { DOCKER_CONFIG: directory };
}

async function buildImage(kit, build, tag, args, env, metadataFile) {
  const { image } = build;
  console.log(`Building ${image}:${tag}`);
  const options = dockerfileArgs(build, `type=image,name=${image}:${tag},push=true`, args);
  options.push('--metadata-file', metadataFile);
  try {
    await buildctl(kit, options, env);
    const metadata = parseJSON(readFileSync(metadataFile, 'utf8'), 'buildctl metadata');
    const digest = metadata?.['containerimage.digest'];
    if (typeof digest !== 'string' || !DIGEST.test(digest)) {
      throw new Error('buildctl did not report a pushed digest');
    }
    return { image, digest };
  } catch (error) {
    throw new Error(`${image}: ${error.message}`);
  }
}

async function push(builds, tag, kit, args, directory) {
  const env = registryAuth(builds, directory);
  await verifyWorker(kit, { env });
  const results = await Promise.allSettled(builds.map((build, index) => {
    const metadata = join(directory, `metadata-${index}.json`);
    return buildImage(kit, build, tag, args, env, metadata);
  }));
  const failures = results.filter(result => result.status === 'rejected');
  if (failures.length) throw new Error(failures.map(result => result.reason.message).join('\n'));
  return results.map(result => result.value);
}

function imageOptions() {
  const args = buildArgs();
  const source = input('source');
  const revision = input('revision');
  if (source) {
    const url = URL.canParse(source) && new URL(source);
    if (!url || url.protocol !== 'https:' || url.username || url.password || url.search || url.hash ||
        /[\0\r\n]/.test(source)) {
      throw new Error('Expected a public HTTPS repository URL for source');
    }
    args.push('--opt', `label:org.opencontainers.image.source=${source}`);
  }
  if (revision) {
    if (!/^[a-f0-9]{40}$/.test(revision)) throw new Error('Expected a full Git SHA for revision');
    args.push('--opt', `label:org.opencontainers.image.revision=${revision}`);
  }
  return args;
}

async function main() {
  const builds = resolveBuilds();
  const tag = input('tag', process.env.GITHUB_SHA?.trim());
  if (!TAG.test(tag)) throw new Error('Expected a valid image tag; set tag or run from a commit');
  const kit = buildkit();
  const args = imageOptions();
  const directory = mkdtempSync(join(tmpdir(), 'krunner-build-'));
  let completed;
  try {
    completed = await push(builds, tag, kit, args, directory);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }

  const digests = Object.fromEntries(completed.map(({ image, digest }) => [image, digest]));
  const refs = Object.fromEntries(completed.map(({ image, digest }) => [image, `${image}@${digest}`]));
  writeOutputs({
    images: JSON.stringify(completed.map(({ image }) => image)),
    digests: JSON.stringify(digests),
    refs: JSON.stringify(refs),
  });
}

action(main);
