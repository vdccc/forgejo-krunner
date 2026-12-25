'use strict';

const { execFileSync } = require('node:child_process');
const { appendFileSync } = require('node:fs');

const IMAGE_PATTERN = /^[^/,\s@]+(?:\/[^/,\s:@]+)+$/;
const IMAGE_NAME_PATTERN = /^[a-z0-9]+(?:[._-][a-z0-9]+)*$/;
const TAG_PATTERN = /^[\w][\w.-]{0,127}$/;
const DIGEST_PATTERN = /^sha256:[a-f0-9]{64}$/;

function input(name, fallback = '') {
  const value = process.env[`INPUT_${name.toUpperCase()}`];
  return value === undefined || value === '' ? fallback : value;
}

function branchHead() {
  const {
    GITHUB_SERVER_URL: server,
    GITHUB_REPOSITORY: repository,
    GITHUB_REF: ref,
    INPUT_TOKEN: token,
  } = process.env;
  if (!server?.startsWith('https://') || !repository || !ref?.startsWith('refs/heads/') || !token) {
    throw new Error('Promotion requires an authenticated Forgejo branch run over HTTPS');
  }
  const auth = Buffer.from(`x-access-token:${token}`).toString('base64');
  const output = execFileSync('git', [
    '--config-env=http.extraHeader=FORGEJO_AUTH_HEADER',
    'ls-remote',
    '--exit-code',
    `${server}/${repository}.git`,
    ref,
  ], {
    encoding: 'utf8',
    env: { ...process.env, FORGEJO_AUTH_HEADER: `Authorization: Basic ${auth}` },
  });
  return output.trim().split('\t')[0];
}

function resolveDigest(image, tag) {
  const digest = execFileSync('crane', ['digest', `${image}:${tag}`], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
  }).trim();
  if (!DIGEST_PATTERN.test(digest)) {
    throw new Error(`Invalid digest for ${image}`);
  }
  return `${image}@${digest}`;
}

function publish(images, sourceTag, targetTag, commit) {
  if (branchHead() !== commit) {
    return false;
  }
  const sources = images.map(image => resolveDigest(image, sourceTag));
  if (branchHead() !== commit) {
    return false;
  }
  for (const source of sources) {
    execFileSync('crane', ['tag', source, targetTag], { stdio: 'inherit' });
  }
  return true;
}

function resolveImageName(raw) {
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

function parseImages(raw) {
  let images;
  try {
    images = JSON.parse(raw);
  } catch {
    throw new Error('Expected a list of image names without tags');
  }
  if (!Array.isArray(images) || images.length === 0 ||
      images.some(image => typeof image !== 'string' || !image)) {
    throw new Error('Expected a list of image names without tags');
  }
  try {
    return images.map(resolveImageName);
  } catch {
    throw new Error('Expected a list of image names without tags');
  }
}

function main() {
  const sourceTag = input('source_tag');
  const targetTag = input('target_tag', 'latest');
  if (!sourceTag || !TAG_PATTERN.test(sourceTag) || !TAG_PATTERN.test(targetTag) || sourceTag === targetTag) {
    throw new Error('Expected distinct valid source and destination image tags');
  }
  const images = parseImages(input('images'));
  const promoted = publish(images, sourceTag, targetTag, process.env.GITHUB_SHA);
  if (!promoted) {
    console.log('Branch advanced; skipping publication');
  }
  appendFileSync(process.env.GITHUB_OUTPUT, `promoted=${promoted}\n`);
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
