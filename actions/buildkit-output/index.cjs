'use strict';

const { mkdirSync } = require('node:fs');
const {
  action, input, validatePath, buildSpec, buildArgs, buildkit, verifyWorker, buildctl, dockerfileArgs,
} = require('../shared.cjs');

async function main() {
  const build = buildSpec();
  const output = validatePath(input('output'), 'output');
  if (output.includes(',')) throw new Error('Output directory cannot contain commas');
  const args = dockerfileArgs(build, `type=local,dest=${output}`, buildArgs());
  const kit = buildkit();
  await verifyWorker(kit);
  mkdirSync(output, { recursive: true });
  console.log(`Building ${build.dockerfile} into ${output}`);
  await buildctl(kit, args);
}

action(main);
