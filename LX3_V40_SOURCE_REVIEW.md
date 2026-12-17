# LX3 HEV build 40 source review

The LX3 port is based on ajouatom carrot-wip at bbb052c97, with 0627-lx3-hev as its public starting point. This snapshot combines the runtime source from the local build 37 base, the build 38 MDPS forwarding change, and the files applied directly to the device for build 40. The warning timeline supplied for review came from builds 38 and 39. Build 39 added a passive recorder.

Start by reviewing [hyundaicanfd.py](opendbc_repo/opendbc/car/hyundai/hyundaicanfd.py), the [Hyundai CAN FD safety path](opendbc_repo/opendbc/safety/safety/safety_hyundai_canfd.h), and the [LX3 DBC](opendbc_repo/opendbc/dbc/generator/hyundai/hyundai_canfd_lx3_hev.dbc). See [source checksums](docs/lx3-v40-device-source-sha256.json) for the files checked against the build 40 installation record. Runtime source outside that list is reconstructed from the local base.

This is a review snapshot. Build and deployment automation, signed firmware and OTA bundles, device configuration, credentials, test recordings, and personal logs are outside its scope. The optional passive recorder includes a disabled device-verification function in this public copy.
