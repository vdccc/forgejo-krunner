'use strict';

const {
  DIGEST, TAG, action, input, parseJSON, resolveImageName, run, writeOutputs,
} = require('../shared.cjs');

async function branchHead() {
  const { GITHUB_SERVER_URL: server, GITHUB_REPOSITORY: repository, GITHUB_REF: ref } = process.env;
  const token = input('token');
  if (!/^https:\/\/[^/@?#\\\s]+(?:\/[^?#\\\s]*)?$/i.test(server) ||
      !repository || !ref?.startsWith('refs/heads/') || !token) {
    throw new Error('Promotion requires an authenticated Forgejo branch run over HTTPS');
  }
  const auth = Buffer.from(`x-access-token:${token}`).toString('base64');
  const output = await run('git', [
    '--config-env=http.extraHeader=FORGEJO_AUTH_HEADER', '-c', 'http.followRedirects=false',
    'ls-remote', '--exit-code', `${server.replace(/\/+$/, '')}/${repository}.git`, ref,
  ], { FORGEJO_AUTH_HEADER: `Authorization: Basic ${auth}`, GIT_TERMINAL_PROMPT: '0' });
  const [head, branch] = output.split('\t');
  if (!head || branch !== ref) throw new Error('Cannot verify branch head');
  return head;
}

async function publish(images, sourceTag, targetTag, commit) {
  if (await branchHead() !== commit) return false;
  const sources = [];
  for (const image of images) {
    const digest = await run('crane', ['digest', `${image}:${sourceTag}`]);
    if (!DIGEST.test(digest)) throw new Error(`Invalid digest for ${image}`);
    sources.push(`${image}@${digest}`);
  }
  if (await branchHead() !== commit) return false;

  for (const [index, source] of sources.entries()) {
    try {
      await run('crane', ['tag', source, targetTag]);
    } catch {
      throw new Error(`Failed to tag ${images[index]}:${targetTag}; ` +
        `${index} of ${sources.length} updates confirmed. Check registry tags before retrying.`);
    }
  }
  return true;
}

async function main() {
  const sourceTag = input('source_tag');
  const targetTag = input('target_tag', 'latest');
  if (!TAG.test(sourceTag) || !TAG.test(targetTag) || sourceTag === targetTag) {
    throw new Error('Expected distinct valid source and destination image tags');
  }
  const names = parseJSON(input('images'), 'images');
  if (!Array.isArray(names) || !names.length) throw new Error('Expected a list of image names');
  const images = names.map(resolveImageName);
  const promoted = await publish(images, sourceTag, targetTag, process.env.GITHUB_SHA);
  if (!promoted) console.log('Branch advanced; skipping publication');
  writeOutputs({ promoted });
}

action(main);
