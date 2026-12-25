# Third-party notices

The [project license](LICENSE) covers forgejo-krunner's own code. The following components retain their upstream licenses.

## Forgejo Runner plugin protocol

The plugin imports the generated [v1alpha bindings](https://code.forgejo.org/forgejo/runner/src/tag/v13.3.0/act/plugin/proto/v1alpha) from Forgejo Runner v13.3.0. The MIT grant covers the protocol and its generated derivatives, not the entire Runner. Runner itself runs in a separate container. The [integration tests](integration/go.mod) also use the GPL-3.0-or-later Runner execution engine.

```text
MIT License

Copyright 2026 The Forgejo Authors. All rights reserved.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

## Image contents

Both images include this file, the GPL and the Go license under `/usr/share/licenses/forgejo-krunner/`.

- **Plugin:** [go.mod](go.mod) pins the Go dependencies, including Kubernetes client-go and gRPC (Apache-2.0). The plugin image collects top-level license and notice files for the modules used by the build under `modules/`. The protocol exception above applies even though the Runner module's root license is GPL.
- **Job:** [Node.js](https://github.com/nodejs/node/blob/v24.24.0/LICENSE) includes its dependency notices in the Node distribution license. `buildctl` comes from [BuildKit](https://github.com/moby/buildkit/blob/v0.35.2/LICENSE) (Apache-2.0). The image includes `LICENSE.node` and `LICENSE.buildkit`. Ubuntu packages have their own licensing terms; consult the package copyright files under `/usr/share/doc/` and the matching Ubuntu source packages.
  The job image also includes [crane](https://github.com/google/go-containerregistry/blob/v0.22.1/LICENSE) and [Helm](https://github.com/helm/helm/blob/v3.20.2/LICENSE), both Apache-2.0, with their upstream notices as `LICENSE.crane` and `LICENSE.helm`.

## Redistributing builds

When distributing GPL-covered binaries, provide the corresponding source for the exact build, including required build scripts and dependencies, under [GPLv3 §6](https://www.gnu.org/licenses/gpl-3.0.html#section6). Keep the source revision and build instructions accessible alongside published artifacts. Check the notices and source requirements of the exact base image, packages and bundled tools you redistribute. This file is not a complete inventory of those upstream distributions.
