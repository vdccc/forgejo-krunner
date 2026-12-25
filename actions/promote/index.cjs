const { execFileSync } = require('node:child_process');
const { appendFileSync } = require('node:fs');

function branchHead() {
  const { GITHUB_SERVER_URL: server, GITHUB_REPOSITORY: repo, GITHUB_REF: ref, INPUT_TOKEN: token } = process.env;
  if (!server?.startsWith('https://') || !repo || !ref?.startsWith('refs/heads/') || !token) {
    throw new Error('Promotion requires an authenticated Forgejo branch run over HTTPS');
  }
  const auth = Buffer.from(`x-access-token:${token}`).toString('base64');
  const result = execFileSync('git', [
    '--config-env=http.extraHeader=FORGEJO_AUTH_HEADER',
    'ls-remote', '--exit-code', `${server}/${repo}.git`, ref,
  ], { encoding: 'utf8', env: { ...process.env, FORGEJO_AUTH_HEADER: `Authorization: Basic ${auth}` } });
  return result.trim().split('\t')[0];
}

function publish(images, sourceTag, targetTag) {
  const sources = images.map(image => {
    const digest = execFileSync('crane', ['digest', `${image}:${sourceTag}`], {
      encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
    }).trim();
    if (!/^sha256:[a-f0-9]{64}$/.test(digest)) throw new Error(`Invalid digest for ${image}`);
    return `${image}@${digest}`;
  });
  if (branchHead() !== process.env.GITHUB_SHA) return false;

  for (const source of sources) {
    execFileSync('crane', ['tag', source, targetTag], { stdio: 'inherit' });
  }
  return true;
}

const sourceTag = process.env.INPUT_SOURCE_TAG;
const targetTag = process.env.INPUT_TARGET_TAG || 'latest';
const images = JSON.parse(process.env.INPUT_IMAGES);
const tagPattern = /^[\w][\w.-]{0,127}$/;
if (!sourceTag || !tagPattern.test(sourceTag) || !tagPattern.test(targetTag) || sourceTag === targetTag) {
  throw new Error('Expected distinct valid source and destination image tags');
}
if (!Array.isArray(images) || !images.length || images.some(image =>
  typeof image !== 'string' || !/^[^,\s@]+\/[^/,\s:@]+$/.test(image))) {
  throw new Error('Expected a list of image names without tags');
}
const promoted = branchHead() === process.env.GITHUB_SHA && publish(images, sourceTag, targetTag);
if (!promoted) console.log('Branch advanced; skipping publication');
appendFileSync(process.env.GITHUB_OUTPUT, `promoted=${promoted}\n`);
