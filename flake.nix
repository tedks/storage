{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    nixpkgs-fuse2.url = "github:NixOS/nixpkgs/nixos-23.05";
    nixpkgs-bazel.url = "github:NixOS/nixpkgs/56c02bc00adcf003215cc4bd996d6efaf4cff188";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, nixpkgs-fuse2, nixpkgs-bazel, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        fuse2 = (import nixpkgs-fuse2 { inherit system; }).fuse;
        python = pkgs.python311;

        # fusepy loads libfuse 2 (libfuse.so.2), which many hosts no longer
        # install. Precedence: a non-empty FUSE_LIBRARY_PATH already in the
        # environment is kept; else a host libfuse 2 in the linker cache is
        # left to fusepy's find_library, because it is built for the host
        # glibc that Bazel's Python uses and nixpkgs' build can need a newer
        # one; else fusepy is pointed at nixpkgs' build. This runs in
        # shellHook (nix develop, nix-direnv), so tools that import only the
        # derivation's variables, e.g. `nix print-dev-env --json`, do not
        # see it.
        # Only the library output: pkgs.fuse2 in `packages` would put its
        # non-setuid fusermount on PATH ahead of the host's setuid one. This
        # libfuse runs /run/wrappers/bin/fusermount (NixOS), then the first
        # fusermount on PATH.
        # Only a host library for this system's ABI counts (an i386 one on
        # x86_64 is not loadable), matched by prefix on the ldconfig -p tag,
        # e.g. "libfuse.so.2 (libc6,x86-64) => ...", as CPython's
        # find_library matches it on x86_64.
        ldconfigAbi = {
          x86_64-linux = "libc6,x86-64";
          aarch64-linux = "libc6,AArch64";
        }.${system} or "libc6";
        libfuse2Hook = pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
          case "$(/sbin/ldconfig -p 2>/dev/null)" in
            *"libfuse.so.2 (${ldconfigAbi}"*) ;;
            *) export FUSE_LIBRARY_PATH="''${FUSE_LIBRARY_PATH:-${fuse2.out}/lib/libfuse.so.2}" ;;
          esac
          echo "  libfuse2:  ''${FUSE_LIBRARY_PATH:-host, via find_library}"
        '';

        # The `storage` CLI, for installing with nix profile or Home Manager.
        # The same Python as the dev shell and Bazel, which the tests cover.
        # nixpkgs' fusepy loads nixpkgs' libfuse 2 (FUSE_LIBRARY_PATH still
        # overrides it), and this Python uses nixpkgs' glibc, so it loads on
        # any host. Mounting still needs a setuid fusermount from the host on
        # PATH, as under Environment in AGENTS.md. On a non-NixOS host that
        # glibc cannot load the host's NSS modules (e.g. nss-mdns for .local
        # names) and there is usually no nscd to ask, so the SSH member falls
        # back to the host's getent when a lookup fails (storage/backends/
        # ssh.py). Wrapping this with the host's or nixpkgs' NSS modules on
        # LD_LIBRARY_PATH would leak into the host ssh and rsync it runs.
        storage = python.pkgs.buildPythonApplication {
          pname = "storage";
          version = "0.1.0";
          pyproject = true;
          # Only what setup.py packages, so a docs or tests commit on master
          # does not rebuild every host's storage.
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [ ./setup.py ./storage ];
          };
          build-system = [ python.pkgs.setuptools ];
          dependencies = with python.pkgs; [
            click
            cryptography
            fusepy
            paramiko
            pyyaml
            xxhash
          ];
          # The suites need FUSE mounts and run under Bazel; see AGENTS.md.
          doCheck = false;
          pythonImportsCheck = [ "storage.cli" "storage.fs" "storage.backends.ssh" ];
          meta = {
            description = "FUSE meta-filesystem over local and remote storage members";
            license = pkgs.lib.licenses.agpl3Plus;
            mainProgram = "storage";
            platforms = pkgs.lib.platforms.linux;
          };
        };
      in
      {
        packages.default = storage;
        packages.storage = storage;

        # Only the opt-in Bazel actions need OCaml and its native linker.
        devShells.ocaml = self.devShells.${system}.default.overrideAttrs (_: {
          STORAGE_FUSE2 = "${fuse2.out}";
          STORAGE_OCAML_PATH = pkgs.lib.makeBinPath [
            pkgs.ocaml
            pkgs.stdenv.cc
            pkgs.binutils
            pkgs.coreutils
          ];
        });

        devShells.default = pkgs.mkShell {
          JAVA_HOME = pkgs.jdk21_headless.home;
          packages = [
            nixpkgs-bazel.legacyPackages.${system}.bazel_8
            # Bazel 8.7.0 needs a Java 21 runtime (class-file version 65).
            pkgs.jdk21_headless
            pkgs.git
            pkgs.direnv
            pkgs.nix-direnv
            python
            python.pkgs.pip
            python.pkgs.virtualenv
          ];

          shellHook = ''
            echo "Entering storage dev shell"
            echo "  bazel:     $(bazel --version)"
            echo "  java:      $(java -version 2>&1 | head -n 1)"
            echo "  python:    $(python3 --version)"
            echo "  pip:       $(pip --version)"
            echo "  virtualenv $(virtualenv --version)"
            echo "  direnv:    $(direnv version 2>/dev/null || true)"
            ${libfuse2Hook}
            echo "Hint: run 'direnv allow' after adding the hook to your shell to auto-enter this flake."
          '';
        };
      });
}
