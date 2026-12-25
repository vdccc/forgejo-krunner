const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { basename, dirname } = require('node:path');

function buildOptions(image, definition, tag, buildArgs) {
  const { dockerfile, context = '.', target } = definition;
  if (!dockerfile || typeof dockerfile !== 'string' || typeof context !== 'string') {
    throw new Error(`Expected a Dockerfile and a context path for ${image}`);
  }
  const options = [
    '--local', `context=${context}`,
    '--local', `dockerfile=${dirname(dockerfile)}`,
    '--opt', `filename=${basename(dockerfile)}`,
    '--output', `type=image,name=${image}:${tag},push=true`,
  ];
  if (target) options.push('--opt', `target=${target}`);
  for (const [key, value] of buildArgs) options.push('--opt', `build-arg:${key}=${value}`);
  return options;
}

function build(address, tlsDir, image, options) {
  const args = ['--addr', address, '--tlsdir', tlsDir, 'build',
    '--progress=plain', '--frontend', 'dockerfile.v0'];
  console.log(`Building ${image}`);
  return new Promise((resolve, reject) => {
    const process = spawn('buildctl', args.concat(options), { stdio: 'inherit' });
    process.on('error', reject);
    process.on('close', (code, signal) => {
      if (code === 0) resolve();
      else reject(new Error(`${image}: buildctl exited with ${signal || code}`));
    });
  });
}

async function main() {
  const { BUILDKIT_HOST: address, BUILDKIT_TLS_DIR: tlsDir, INPUT_TAG: tag } = process.env;
  if (!address || !tlsDir) throw new Error('Run buildkit-connect before building images');
  if (!tag || !/^[\w][\w.-]{0,127}$/.test(tag)) throw new Error('Invalid image tag');

  const definitions = JSON.parse(process.env.INPUT_BUILDS);
  if (!Array.isArray(definitions) || !definitions.length) throw new Error('Expected a list of builds');
  const images = definitions.map(({ image }) => image);
  const validImage = /^[^,\s@]+\/[^/,\s:@]+$/;
  if (images.some(image => typeof image !== 'string' || !validImage.test(image)) ||
      new Set(images).size !== images.length) throw new Error('Expected unique image names without tags');

  const buildArgs = Object.entries(JSON.parse(process.env.INPUT_BUILD_ARGS || '{}'));
  const builds = definitions.map((definition, index) =>
    buildOptions(images[index], definition, tag, buildArgs));
  const results = await Promise.allSettled(builds.map((options, index) =>
    build(address, tlsDir, images[index], options)));
  const failures = results.flatMap(result => result.status === 'rejected' ? [result.reason.message] : []);
  if (failures.length) throw new Error(failures.join('\n'));

  appendFileSync(process.env.GITHUB_OUTPUT, `images=${JSON.stringify(images)}\n`);
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
