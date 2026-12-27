# Packages that cannot hurt us whatever is found in them (just scan). Single findings: .trivyignore.yaml
package trivy

import rego.v1

default ignore := false

# Header files for compiling something against the kernel. Nothing of it runs: the kernel is that of the host.
ignore if input.PkgName == "linux-libc-dev"
