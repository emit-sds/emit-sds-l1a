### Changelog

All notable changes to this project will be documented in this file. Dates are displayed in UTC.

#### [v1.7.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.6.1...v1.7.0)

> 1 December 2026

* Environment an dependency updates by @adamchlus in https://github.com/emit-sds/emit-sds-l1a/pull/18

#### [v1.6.1](https://github.com/emit-sds/emit-sds-l1a/compare/v1.6.0...v1.6.1)

> 3 September 2026

* Require at least 2 valid GPS times for line fitting by @adamchlus in https://github.com/emit-sds/emit-sds-l1a/pull/16

#### [v1.6.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.5.2...v1.6.0)

> 5 November 2025

* Update software versions by @winstonolson in https://github.com/emit-sds/emit-sds-l1a/pull/14


#### [v1.5.2](https://github.com/emit-sds/emit-sds-l1a/compare/v1.5.1...v1.5.2)

> 8 September 2025

- Support FSW v1.5.0 Enhanced Cloud Screening by @winstonolson in https://github.com/emit-sds/emit-sds-l1a/pull/12

#### [v1.5.1](https://github.com/emit-sds/emit-sds-l1a/compare/v1.5.0...v1.5.1)

> 17 November 2022

- Ignore duplicate coarse times [`b1db604`](https://github.com/emit-sds/emit-sds-l1a/commit/b1db6041f1ef8b95d4be331867874b34a6d3667d)
- Update version to 1.5.1 [`eb77b22`](https://github.com/emit-sds/emit-sds-l1a/commit/eb77b22ac8ac88e8e125e81943fde758a7ed59ab)

#### [v1.5.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.4.1...v1.5.0)

> 17 October 2022

- Merge develop into main for v1.5.0 [`#10`](https://github.com/emit-sds/emit-sds-l1a/pull/10)
- Corrupt frame handling in reassembly [`#9`](https://github.com/emit-sds/emit-sds-l1a/pull/9)
- Merge IOC hotfixes into develop [`#8`](https://github.com/emit-sds/emit-sds-l1a/pull/8)
- Save corrupt frames with '9' as acquisition status. During reassembly only use these frames if data is not compressed. [`8ce2620`](https://github.com/emit-sds/emit-sds-l1a/commit/8ce26200972cb2d3ebca109977b7c37abe9da578)
- Fill in missing gps times in line timestamps file [`e42477c`](https://github.com/emit-sds/emit-sds-l1a/commit/e42477cfb9372bdffb03fea655ba7870907214fb)
- Add util for checking packet order in HOSC data. [`f2e0519`](https://github.com/emit-sds/emit-sds-l1a/commit/f2e0519b8f8dc3e7d19ce2326990b08b9a5eeb53)

#### [v1.4.1](https://github.com/emit-sds/emit-sds-l1a/compare/v1.4.0...v1.4.1)

> 26 July 2022

- Merge develop into main for v1.4.1 [`#7`](https://github.com/emit-sds/emit-sds-l1a/pull/7)
- Update change log [`bfc5933`](https://github.com/emit-sds/emit-sds-l1a/commit/bfc59333caa4f8aefd211211748feca0886081e6)
- Update version to 1.4.1 [`69d7df0`](https://github.com/emit-sds/emit-sds-l1a/commit/69d7df0bb6b9695a0ee11dd0b8ff94738f3ef6b3)
- Use 7 digit default orbit id [`e073e9e`](https://github.com/emit-sds/emit-sds-l1a/commit/e073e9e3e50428477797de4533e017b2d03cd5a4)

#### [v1.4.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.3.0...v1.4.0)

> 22 July 2022

- Merge develop into main for v1.4.0 [`#6`](https://github.com/emit-sds/emit-sds-l1a/pull/6)
- Dcid report [`#5`](https://github.com/emit-sds/emit-sds-l1a/pull/5)
- FSW 1.3 CCSDS update and pkt_format switch [`#4`](https://github.com/emit-sds/emit-sds-l1a/pull/4)
- Update ScienceDataPacket and SciencePacketProcessor to use new fsw_ver switch. [`f934b92`](https://github.com/emit-sds/emit-sds-l1a/commit/f934b925858892415d98d5d81bd7f0ea3faa06f1)
- Add dcid_reassembly_report.txt that includes reassembly stats for all acquisitions. [`fc290cd`](https://github.com/emit-sds/emit-sds-l1a/commit/fc290cd720e3762984f4c338898598950f4ece7c)
- Remove checking for pad byte flag. Instead increase secondary header size to 13. Add real_pkt_data_len. Compute num_garbage_bytes. Update data getter and setter. Update crc calculation. Update all places in code where partial or garbage packets are created. [`90263ec`](https://github.com/emit-sds/emit-sds-l1a/commit/90263eca8e457d7a79a57cf39f4de7d49f0aa544)

#### [v1.3.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.2.0...v1.3.0)

> 6 June 2022

- Merge develop into main for v1.3.0 [`#3`](https://github.com/emit-sds/emit-sds-l1a/pull/3)
- J2000 and BAD timing [`#2`](https://github.com/emit-sds/emit-sds-l1a/pull/2)
- Check number of valid lines and instrument mode [`#1`](https://github.com/emit-sds/emit-sds-l1a/pull/1)
- Pre ioc ccsds updates [`#21`](https://github.com/emit-sds/emit-sds-l1a/pull/21)
- update LICENSE and README [`ec26b1e`](https://github.com/emit-sds/emit-sds-l1a/commit/ec26b1ecb48d0601bab1803671cca1deb8a1896f)
- Check frame instrument modes for consistency and add mode description to report. [`c3244ab`](https://github.com/emit-sds/emit-sds-l1a/commit/c3244ab2132e8786ef162cfd65a7c8581a26e3a9)
- Update change log [`8078f17`](https://github.com/emit-sds/emit-sds-l1a/commit/8078f177a39a61b265e7611fe530f5afaaaabd18)

#### [v1.2.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.1.0...v1.2.0)

> 18 March 2022

- Merge develop to main for v1.2.0 [`#20`](https://github.com/emit-sds/emit-sds-l1a/pull/20)
- Add raw waterfall script [`37f5a31`](https://github.com/emit-sds/emit-sds-l1a/commit/37f5a314e622432c0413d84caa0c0fd9183f6cc9)
- Fix PEP8 [`0ccb1f1`](https://github.com/emit-sds/emit-sds-l1a/commit/0ccb1f1cd9170e560227d7f59302f5640dd1d305)
- Update change log [`b090e59`](https://github.com/emit-sds/emit-sds-l1a/commit/b090e597495bf3d1e5a360a8eaca2d4253ffb7b2)

#### [v1.1.0](https://github.com/emit-sds/emit-sds-l1a/compare/v1.0.0...v1.1.0)

> 28 February 2022

- Merge develop to main for v1.1.0 [`#19`](https://github.com/emit-sds/emit-sds-l1a/pull/19)
- CCSDS format change [`#18`](https://github.com/emit-sds/emit-sds-l1a/pull/18)
- CCSDS format change [`#17`](https://github.com/emit-sds/emit-sds-l1a/pull/17)
- Add pad_byte_flag and use it to get and set data property to include the garbage pad byte or not. [`eb182c3`](https://github.com/emit-sds/emit-sds-l1a/commit/eb182c36b5f34c70586799cee9d6e9327f67ddcb)
- Update changelog. [`b037da5`](https://github.com/emit-sds/emit-sds-l1a/commit/b037da57e32452c67848adf196b5181e9ee6d236)
- Update version to 1.1.0 [`401c442`](https://github.com/emit-sds/emit-sds-l1a/commit/401c4420350206989053e70fc876d693ae458d42)

### [v1.0.0](https://github.com/emit-sds/emit-sds-l1a/compare/v0.4.1...v1.0.0)

> 9 February 2022

- Merge develop to main for 1.0.0 [`#16`](https://github.com/emit-sds/emit-sds-l1a/pull/16)
- Add changelog [`b501999`](https://github.com/emit-sds/emit-sds-l1a/commit/b5019998362a6b8cba141073c29e8221544cc8c0)
- Use the out_arr to lookup the BAD coarse time instead of doing a range from min time to max time. [`c06ed6b`](https://github.com/emit-sds/emit-sds-l1a/commit/c06ed6bbeac405fc788053e2281d4f6f4f788a14)
- Change version to 1.0.0 [`824959d`](https://github.com/emit-sds/emit-sds-l1a/commit/824959d6dfd11bcb9f1c139701f32e800d39bb06)

#### [v0.4.1](https://github.com/emit-sds/emit-sds-l1a/compare/v0.4.0...v0.4.1)

> 31 January 2022

- Merge develop into main for v0.4.1 [`#15`](https://github.com/emit-sds/emit-sds-l1a/pull/15)
- Update readme to conform to PGE specification. [`d0e6d52`](https://github.com/emit-sds/emit-sds-l1a/commit/d0e6d5232626f91213223631974c1248bf65dd5b)
- Update readme [`cb36edd`](https://github.com/emit-sds/emit-sds-l1a/commit/cb36edd188d7e399352cb6fb73d0f23694ebebeb)
- Update changelog [`7e445ac`](https://github.com/emit-sds/emit-sds-l1a/commit/7e445ac4c5d27d52af2e6190fee7e61761dd6863)

#### [v0.4.0](https://github.com/emit-sds/emit-sds-l1a/compare/v0.3.0...v0.4.0)

> 20 January 2022

- Merge develop for release 0.4.0 [`#14`](https://github.com/emit-sds/emit-sds-l1a/pull/14)
- Bad start stop [`#13`](https://github.com/emit-sds/emit-sds-l1a/pull/13)
- Bad reformatting [`#12`](https://github.com/emit-sds/emit-sds-l1a/pull/12)
- Line timestamp  [`#11`](https://github.com/emit-sds/emit-sds-l1a/pull/11)
- Split acquisitions [`#10`](https://github.com/emit-sds/emit-sds-l1a/pull/10)
- Create initial framework of BAD reformatting. Read in STO file. Start to write out NetCDF file. [`dc47683`](https://github.com/emit-sds/emit-sds-l1a/commit/dc47683868950c6290e98aa55dd30086f4d0ea91)
- Use start time in frame filename instead of os time. Write report files per acquisition providing details (missing frames, cloudy frames, decompression failures) per acquisition instead of for the entire data collection. [`fa48545`](https://github.com/emit-sds/emit-sds-l1a/commit/fa48545c17f0cad8a2ce083cbb0da4e89524c1a0)
- Move reassembly code to its own function and iterate over frames using chunksize [`391c4d9`](https://github.com/emit-sds/emit-sds-l1a/commit/391c4d9d02279eb9fb92785933b4e5c6303acfc4)

#### [v0.3.0](https://github.com/emit-sds/emit-sds-l1a/compare/v0.2.0...v0.3.0)

> 25 October 2021

- Merge develop for version 0.3.0 [`#9`](https://github.com/emit-sds/emit-sds-l1a/pull/9)
- Frame span ccsds [`#8`](https://github.com/emit-sds/emit-sds-l1a/pull/8)
- Test fpa data [`#7`](https://github.com/emit-sds/emit-sds-l1a/pull/7)
- Add bytes read since last index into report. [`d1cd9f4`](https://github.com/emit-sds/emit-sds-l1a/commit/d1cd9f42b76e95d3b09b29ed8cd22254bc07269b)
- Use frame_count_pre and frame_count_post to distinguish those fields. Add a utility to rename a frame with different frame num and expected num of frames. [`3cb1d72`](https://github.com/emit-sds/emit-sds-l1a/commit/3cb1d727fffd25bea8b496f058ebdbf5d7393cac)
- Change course to coarse. [`8695c04`](https://github.com/emit-sds/emit-sds-l1a/commit/8695c04f22962bb53c296a46317c9dd6e60e8709)

#### [v0.2.0](https://github.com/emit-sds/emit-sds-l1a/compare/v0.1.0...v0.2.0)

> 31 August 2021

- Merge develop into main for SDS Release 2 [`#6`](https://github.com/emit-sds/emit-sds-l1a/pull/6)
- Check Frame Report [`#5`](https://github.com/emit-sds/emit-sds-l1a/pull/5)
- Rawqa [`#4`](https://github.com/emit-sds/emit-sds-l1a/pull/4)
- Update ccsds depacketization for engineering and science [`#3`](https://github.com/emit-sds/emit-sds-l1a/pull/3)
- Frame updates based on latest frame header [`#2`](https://github.com/emit-sds/emit-sds-l1a/pull/2)
- Integrate decompression [`#1`](https://github.com/emit-sds/emit-sds-l1a/pull/1)
- Add ccsds code (formerly in emit-l0-sds repo). [`c56bbdd`](https://github.com/emit-sds/emit-sds-l1a/commit/c56bbdd064aa3309a0b9efb6b9c837bf65af5403)
- Use CCSDSPacket base class ScienceDataPacket sub-class. Incorporate latest CCSDS format (w/ secondary header flags and crc). Update ccsds spoofer to match new format. [`f4dcc3d`](https://github.com/emit-sds/emit-sds-l1a/commit/f4dcc3d378ec86939d0aab845113ad0e956bafb2)
- When reading next packet, check for already seen packets (to handle overlap) and PSC mismatch. Ignore already seen packets. If there is a mismatch, then save next packet as a partial and raise exception. This has been tested against various ccsds streams to stress edge cases. [`8209902`](https://github.com/emit-sds/emit-sds-l1a/commit/820990223befd4d098aefc3af58ebaac0fa1ef3f)

#### v0.1.0

> 19 October 2020

- Add initial run script for L1A engineering data [`ea20082`](https://github.com/emit-sds/emit-sds-l1a/commit/ea20082a93a4d7f2086232c009225ca79a8081e2)
- Update README.md [`0ca6e15`](https://github.com/emit-sds/emit-sds-l1a/commit/0ca6e15a94bf8f4f7e9f823bb3829fe0b12f066d)
- Initial commit [`6e2c913`](https://github.com/emit-sds/emit-sds-l1a/commit/6e2c913b2dd184a3986fb10702cf3e706776b782)
