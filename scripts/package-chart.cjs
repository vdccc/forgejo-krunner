'use strict';

const { readFileSync, writeFileSync } = require('node:fs');

function checkVersions(version, appVersion) {
  const semver = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([\w.-]+))?(?:\+([\w.-]+))?$/;
  const match = semver.exec(version);
  if (!match || version.length > 128 || version.includes('_')) throw new Error('Invalid chart version');
  const [, , , , pre, build] = match;
  const invalidPre = pre?.split('.').some(id => !id || /^0\d+$/.test(id));
  if (invalidPre || build?.split('.').includes('')) throw new Error('Invalid chart version');
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,127}$/.test(appVersion)) throw new Error('Invalid app version');
}

function checkImage(ref) {
  const match = /^([a-z0-9.-]+)(?::([1-9]\d{0,4}))?\/(.+)@sha256:[0-9a-f]{64}$/.exec(ref);
  if (!match || Number(match[2]) > 65535) throw new Error('Expected registry/repository@sha256:digest');
  const hostLabel = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
  const component = /^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*$/;
  if (!match[1].split('.').every(label => hostLabel.test(label)) ||
      !match[3].split('/').every(part => component.test(part))) {
    throw new Error('Invalid image registry or repository');
  }
}

// Treat the two empty source keys as a strict contract, not arbitrary YAML to rewrite.
function stage(file, refs) {
  const lines = readFileSync(file, 'utf8').split('\n');
  let inImages = false;
  let sections = 0;
  const replaced = new Set();
  for (const [i, line] of lines.entries()) {
    if (/^[^\s#]/.test(line)) {
      inImages = /^images:\s*$/.test(line);
      if (inImages) sections++;
    }
    if (!inImages) continue;
    const key = /^  (plugin|job):/.exec(line)?.[1];
    if (!key) continue;
    if (replaced.has(key) || line !== `  ${key}: ""`) throw new Error(`Unexpected images.${key}`);
    lines[i] = `  ${key}: ${JSON.stringify(refs[key])}`;
    replaced.add(key);
  }
  if (sections !== 1 || replaced.size !== 2) throw new Error('Expected one images.plugin and images.job');
  writeFileSync(file, lines.join('\n'));
}

const [file, version, appVersion, plugin, job] = process.argv.slice(2);
checkVersions(version, appVersion);
checkImage(plugin);
checkImage(job);
stage(file, { plugin, job });
