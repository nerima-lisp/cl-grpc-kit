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
      treefmt-nix,
    }:
    let
      lib = nixpkgs.lib;
      systems = [
        "x86_64-linux"
        "aarch64-darwin"
      ];
    in
    cl-nix-forge.lib.${builtins.head systems}.mkPackageFlake {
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
          clDeflateKit = forge.lispDerivation {
            pname = "cl-deflate-kit";
            version = "0.5.0";
            lispSystem = "cl-deflate-kit";
            src = cl-deflate-kit.outPath;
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
        ];

      lispCheckDependencies = ctx: [
        cl-weave.packages.${ctx.system}.cl-weave
      ];

      timeoutSeconds = 120;
      docs.root = ./docs;
      docs.orgsite = orgsite;
      treefmt.evalModule = treefmt-nix.lib.evalModule;
    };
}
