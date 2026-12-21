{
  description = "gRPC client and server for Common Lisp";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    cl-nix-forge = {
      url = "github:nerima-lisp/cl-nix-forge/v0.8.0";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.orgsite.follows = "orgsite";
    };

    orgsite = {
      url = "github:nerima-lisp/orgsite/v0.1.0";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    cl-weave = {
      url = "github:nerima-lisp/cl-weave/v1.7.0";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    cl-deflate-kit = {
      url = "github:nerima-lisp/cl-deflate-kit/v0.5.0";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    cl-codec-kit = {
      url = "github:nerima-lisp/cl-codec-kit/v0.6.0";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    cl-http-kit = {
      url = "github:nerima-lisp/cl-http-kit/4b7ead3a652494c289a15284c2c877e4f470002e";
      flake = false;
    };

    cl-http-message-kit = {
      url = "github:nerima-lisp/cl-http-message-kit/v2.0.1";
      flake = false;
    };

    cl-hpack-codec-kit = {
      url = "github:nerima-lisp/cl-hpack-codec-kit/v1.1.2";
      flake = false;
    };

    cl-tls-kit = {
      url = "github:nerima-lisp/cl-tls-kit/v0.5.2";
      flake = false;
    };

    cl-crypto-kit = {
      url = "github:nerima-lisp/cl-crypto-kit/v0.2.2";
      flake = false;
    };

    treefmt-nix = {
      url = "github:numtide/treefmt-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      cl-nix-forge,
      orgsite,
      cl-weave,
      cl-deflate-kit,
      cl-codec-kit,
      cl-http-kit,
      cl-http-message-kit,
      cl-hpack-codec-kit,
      cl-tls-kit,
      cl-crypto-kit,
      treefmt-nix,
    }:
    let
      lib = nixpkgs.lib;
      systems = [
        "x86_64-linux"
        "aarch64-darwin"
      ];
    in
    let
      base = cl-nix-forge.lib.${builtins.head systems}.mkPackageFlake {
        inherit self systems nixpkgs;

        pname = "cl-grpc-kit";
        asd = ./cl-grpc-kit.asd;
        root = ./.;

        meta = {
          description = "gRPC client and server for Common Lisp";
          homepage = "https://github.com/nerima-lisp/cl-grpc-kit";
          license = lib.licenses.mit;
          platforms = lib.platforms.unix;
        };

        lispDependencies =
          ctx:
          let
            forge = cl-nix-forge.lib.${ctx.system};
            externalLispDependencies =
              map
                (
                  drv:
                  forge.fromNixpkgsLisp {
                    inherit drv;
                    lispImplementation = "sbcl";
                  }
                )
                (
                  with ctx.pkgs.sbclPackages;
                  [
                    alexandria
                    bordeaux-threads
                    global-vars
                    trivial-features
                    trivial-garbage
                  ]
                );
            clDeflateKit = forge.lispDerivation {
              pname = "cl-deflate-kit";
              version = "0.5.0";
              lispSystem = "cl-deflate-kit";
              src = cl-deflate-kit.outPath;
            };
            clHpackCodecKit = forge.lispDerivation {
              pname = "cl-hpack-codec-kit";
              version = "1.1.2";
              lispSystem = "cl-hpack-codec-kit";
              src = cl-hpack-codec-kit.outPath;
            };
            clHttpMessageKit = forge.lispDerivation {
              pname = "cl-http-message-kit";
              version = "2.0.1";
              lispSystem = "cl-http-message-kit";
              src = cl-http-message-kit.outPath;
              lispDependencies = [ clHpackCodecKit ];
            };
            clCryptoKit = forge.lispDerivation {
              pname = "cl-crypto-kit";
              version = "0.2.2";
              lispSystem = "cl-crypto-kit";
              src = cl-crypto-kit.outPath;
            };
            clTlsKit = forge.lispDerivation {
              pname = "cl-tls-kit";
              version = "0.5.2";
              lispSystem = "cl-tls-kit";
              src = cl-tls-kit.outPath;
              lispDependencies = [ clCryptoKit ] ++ externalLispDependencies;
            };
            clHttpKit = forge.lispDerivation {
              pname = "cl-http-kit";
              version = "0.7.0";
              lispSystem = "cl-http-kit/tls";
              src = cl-http-kit.outPath;
              lispDependencies = [
                clHttpMessageKit
                clHpackCodecKit
                clTlsKit
                clCryptoKit
              ]
              ++ externalLispDependencies;
            };
            clCodecKit = forge.lispDerivation {
              pname = "cl-codec-kit";
              version = "0.6.0";
              lispSystem = "cl-codec-kit";
              src = cl-codec-kit.outPath;
            };
          in
          [
            clDeflateKit
            clCodecKit
            clHttpKit
            clHttpMessageKit
            clHpackCodecKit
            clTlsKit
            clCryptoKit
          ]
          ++ externalLispDependencies;

        lispCheckDependencies = ctx: [
          cl-weave.packages.${ctx.system}.cl-weave
        ];

        packageArgs = ctx: { nativeBuildInputs = [ ctx.pkgs.openssl ]; };

        overrideOutputs = ctx: {
          apps.test = {
            type = "app";
            program = lib.getExe (
              ctx.pkgs.writeShellApplication {
                name = "cl-grpc-kit-test-with-openssl";
                runtimeInputs = [ ctx.pkgs.openssl ];
                text = ''exec ${ctx.generated.apps.test.program} "$@"'';
              }
            );
          };
        };

        timeoutSeconds = 120;
        docs.root = ./docs;
        docs.orgsite = orgsite;
        treefmt.evalModule = treefmt-nix.lib.evalModule;
      };
    in
    base
    // {
      apps =
        base.apps
        // lib.genAttrs systems (
          system:
          let
            pkgs = nixpkgs.legacyPackages.${system};
            python = pkgs.python3.withPackages (p: [
              p.grpcio
              p.grpcio-tools
            ]);
            client = base.packages.${system}.default;
            interop = pkgs.writeShellScript "cl-grpc-kit-interop" ''
              set -euo pipefail
              cd ${self}
              export CL_SOURCE_REGISTRY="${client.registryPath}:"
              export INTEROP_SBCL=${pkgs.sbcl}/bin/sbcl
              export INTEROP_ROOT=${self}/nix/interop
              ${python}/bin/python ${self}/nix/interop/runner.py
              exec ${interop-server}
            '';
            interop-server = pkgs.writeShellScript "cl-grpc-kit-interop-server" ''
              set -euo pipefail
              export CL_SOURCE_REGISTRY="${client.registryPath}:"
              export INTEROP_SBCL=${pkgs.sbcl}/bin/sbcl
              export INTEROP_OPENSSL=${pkgs.openssl}/bin/openssl
              export INTEROP_ROOT=${self}/nix/interop
              exec ${python}/bin/python ${self}/nix/interop/server-runner.py
            '';
          in
          base.apps.${system}
          // {
            interop = {
              type = "app";
              program = "${interop}";
            };
            interop-server = {
              type = "app";
              program = "${interop-server}";
            };
          }
        );
    };
}
