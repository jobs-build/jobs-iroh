{
  description = "jobs-iroh";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

    systems.url = "github:nix-systems/default";

    # Builds Go programs one package per derivation, with no vendorHash or
    # lockfile to maintain. It runs a Nix-built tool during evaluation
    # (builtins.exec), so evaluating the default devShell or `.#jobs-iroh`
    # needs `--option allow-unsafe-native-code-during-evaluation true`
    # (.envrc passes it for direnv).
    gonixgo = {
      url = "github:draganm/gonixgo/v0.5.0";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.systems.follows = "systems";
    };

  };

  outputs = { self, nixpkgs, systems, gonixgo, ... }@inputs:
    let
      eachSystem = f:
        nixpkgs.lib.genAttrs (import systems)
        (system: f system nixpkgs.legacyPackages.${system});
    in {

      # The four commands. Under legacyPackages, not packages: `nix flake
      # show` does not evaluate it, so it needs no evaluation option.
      legacyPackages = eachSystem (system: pkgs: {
        jobs-iroh = (gonixgo.lib.mkGoEnv { inherit pkgs; }).buildGoApplication {
          pname = "jobs-iroh";
          src = ./.;
          subPackages = [
            "cmd/jobs-server"
            "cmd/jobs-runner"
            "cmd/jobs-client"
            "cmd/jobs-registry"
          ];
          # Pure Go, like the release images and BUILD.jobs.
          CGO_ENABLED = 0;
          # The suite binds iroh endpoints and drives nested sandboxes;
          # TESTS.jobs runs it hermetically.
          doCheck = false;
          meta.license = pkgs.lib.licenses.agpl3Plus;
        };
      });

      # The default shell carries the built commands, so entering it (or
      # direnv reloading it after a source change, see .envrc) rebuilds them.
      devShells = eachSystem (system: pkgs: {
        default = pkgs.mkShell {
          shellHook = ''
            # Set here the env vars you want to be available in the shell
          '';
          hardeningDisable = [ "all" ];

          packages = with pkgs; [
            go
            gh
            self.legacyPackages.${system}.jobs-iroh
          ];
        };

        # The same tools without the built commands. The default shell cannot
        # be entered while the code does not compile or the module does not
        # resolve; this one can, and it needs no evaluation option.
        bare = pkgs.mkShell {
          hardeningDisable = [ "all" ];

          packages = with pkgs; [ go gh ];
        };
      });

      # The build/dev sandbox userland: a FULLY STATIC bash + jq + busybox, with
      # no /nix/store references, so the sandbox needs no /nix bind mount (it is
      # relocatable and hermetic). busybox supplies the coreutils/sed/grep/tar
      # applets; bash and jq are real static builds. The hostshell fetcher
      # materializes this package into the shell artifact.
      packages = eachSystem (system: pkgs: {
        muslRuntime =
          # musl names its dynamic loader per-architecture (ld-musl-x86_64.so.1 on
          # amd64, ld-musl-aarch64.so.1 on arm64). Derive the arch token from the
          # build platform so this evaluates on every system, not just x86_64.
          let muslArch = pkgs.stdenv.hostPlatform.parsed.cpu.name;
          in pkgs.runCommand "jobs-musl-runtime" { } ''
          mkdir -p $out
          # ld-musl-${muslArch}.so.1 is the musl dynamic loader (== libc, self-contained).
          # Use the `.out` output explicitly — it carries lib/ (the default
          # `nix build nixpkgs#musl` would pick the `bin` output, which has no lib/).
          # -L dereferences the loader→libc.so symlink so we copy the real object.
          cp -L ${pkgs.musl.out}/lib/ld-musl-${muslArch}.so.1 $out/ld-musl-${muslArch}.so.1
          # The musl-host rustc/cargo binaries (and unwinding proc-macros/build
          # scripts) are NEEDED-linked against libgcc_s.so.1, which the rust tarball
          # does NOT bundle. Ship the musl-built one — relocatable: it depends only
          # on musl libc (no /nix rpath, no glibc), so the planted loader resolves it.
          cp -L ${pkgs.pkgsMusl.gccForLibs.lib}/lib/libgcc_s.so.1 $out/libgcc_s.so.1
        '';
        shell = pkgs.runCommand "jobs-sandbox-shell" { } ''
          mkdir -p $out/bin
          cp -L ${pkgs.pkgsStatic.bash}/bin/bash      $out/bin/bash
          cp -L ${pkgs.pkgsStatic.jq.bin}/bin/jq      $out/bin/jq
          cp -L ${pkgs.pkgsStatic.busybox}/bin/busybox $out/bin/busybox
          chmod +w $out/bin/bash $out/bin/jq $out/bin/busybox
          # coreutils + friends as busybox applet symlinks (relative → relocatable).
          for t in sh cat ls cp ln mkdir rm mv chmod test true false \
                   env printf dirname basename sed grep tar; do
            ln -s busybox $out/bin/$t
          done
        '';
      });
    };
}
