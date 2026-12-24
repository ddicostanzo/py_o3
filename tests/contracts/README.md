# Vendored run-record contract (tests only)

This directory holds a byte-for-byte copy of the rt-warehouse run-record contract, so that py_o3's own tests can
prove that the run record `load-aria` writes conforms to it. Nothing here ships: the wheel's `only-include` lists
`src/` modules only, and nothing under `src/` imports this package.

**Source commit:** `b93842f2047d864a8b43498fa70bc178de1994dd` of rt-warehouse (`ddicostanzo/rt-warehouse`).

| Here | rt-warehouse path |
|---|---|
| `run_record.py` | `packages/contracts/src/rtw_contracts/run_record.py` |
| `samples/valid/` | `packages/contracts/samples/valid/` |
| `samples/invalid/` | `packages/contracts/samples/invalid/` |
| `samples/invalid_expected.json` | `packages/contracts/samples/invalid_expected.json` |

`__init__.py` is a new py_o3 file (a docstring, no imports), not rt-warehouse's `__init__.py`.

## Deliberate deviation from the contract README

The contract README (`packages/contracts/README.md`, "How a tool vendors the contract") says to put the package
"where the tool's runtime code can import it", because the writers are called when the tool runs. py_o3 vendors
the validator into `tests/` only, as a deliberate deviation: the tool hand-builds its run record (a small, fixed
shape) and takes no runtime dependency on the contract, and the tests prove conformance by reading the written file
back with `load_run_record`. `item_results.py` and `samples/item_results/` are not vendored: py_o3 does not write
item results.

## Conformance checks

`test_vendored_contract.py` runs every sample through `load_run_record`, requires each invalid sample to raise
`RunRecordError` with the `invalid_expected.json` text among its errors, requires the invalid file set to equal the
map's keys, asserts `forbidden_char_count() == FORBIDDEN_CHAR_COUNT` and recomputes the sha256 list below.

Do not edit a vendored file. To update, copy the files again from one new rt-warehouse commit, update the commit
above and regenerate the list.

## sha256 of each vendored file

```
ee7a317f9513fa717f82925c88a3a7a8be3c064a30d42e32214c928f0cf965ec  run_record.py
241c5d6b0e36e8159ef363b6c966031310d7ae147bdb841d5c213c33cd4ce72c  samples/invalid/aborted_without_reason.json
c726399d53ab324c73c7d1849c34b170d39def954e38f1f9b98198b3db846b49  samples/invalid/boolean_count.json
832b640c1b136791501df3dbe93ebec9691db528db922e9f144dadf9d1abcf9f  samples/invalid/code_trailing_space.json
0a1ffb2dd947f7cccf761a183130cd23ecae8461d45ddd603b7919a9263dd0c8  samples/invalid/completed_with_reason.json
297620a2edc58f3725e7138bf4dbccb2f20591d62ba195a9c09658063332b1a7  samples/invalid/control_char_in_code.json
50a3988d544771dd0a7ec2d4e2923375f69024db3663225e478faf539fdd905a  samples/invalid/count_above_int64.json
7ff9aef96884a8f160c2686e26fabea91d1a5c63f79d90ab30c68aa09efa9ff3  samples/invalid/device_name_run_id.json
b52a39dbf26233820e99b6076a892c1ae8ff5dd633275a8c469a9f2a535cf167  samples/invalid/duplicate_component_name.json
c876a6e005e14493f5851c4f840693e4dd89a5c6f48e30d45cb8d1c604c3f8a8  samples/invalid/duplicate_key.json
5ab54c13ce83e997efc5762beaf5fb75e513ba0f6945a1f19c77d627a30e2de6  samples/invalid/duplicate_key_in_report.json
7f510c3892126f0a6712bba299b3c93453be29421168c4b497fafc8884ba2162  samples/invalid/duplicate_reason.json
19e25b266d695337ce8e0c6549b81fa862da6c8544c1973bb63b41186ed0f961  samples/invalid/finished_before_started.json
d507b68666b44331d94ad4b6777807afd0af3ae86b751616b3da370a3e1b1785  samples/invalid/hour_24.json
6e4937948a50ea9dd8a4cadf96fc89ac18caf3c3f1343fd08a6841700082bd76  samples/invalid/missing_run_id.json
87d4ad4b21dcd2b30509ad9b1d4a39e190d0c96eb0a30c17baea745d6c276a00  samples/invalid/nan.json
622f0205745fd014b72b9c5aa0045c97519be2851844b50df9c7ebb8f5b93dc1  samples/invalid/negative_count.json
b30cc47b6752f88cfab2769ee3adf10260e525f819eedc7ae13716e2a3d7208d  samples/invalid/non_hex_commit.json
aa988f9698f901fe2f82a532df257d2f3bfc67667e7355255422780fe1e94749  samples/invalid/report_1e400.json
0283addf0e91337b08ff455e4e179298bb95ba7aa7fe729e80641d794a4db536  samples/invalid/timestamp_without_z.json
0f93ff32c30490e708fe1f534a61e82620c08a2e5fc67addc958b99d29259758  samples/invalid/top_level_not_object.json
1892791ae9f30b3ef98d65fa25d1f85bce8c5201bab1c9697bbe3599b45890f4  samples/invalid/unknown_key_in_reason_not_echoed.json
f3cbee5e749b76113047c2f68ba6def94fd339c47ce27eaee7221e5141ad0c14  samples/invalid/unknown_key_in_tool.json
ff6cecb83cb62a36324ad230d1bb828d5f5e2424920514f4c21b76792ebf4115  samples/invalid/unknown_top_level_key.json
4e97660fe2833a6529d1bad204a5898eb550ca2cb3e332a60bd9b0b27719d72e  samples/invalid/wrong_version.json
2cbed1ea73b4e0c101e171e903bdac81af00ab8cb3ba5c17ee0f14ecd5212ee6  samples/invalid_expected.json
6c9a026421b42078034985cff2f3628f92c75d3411af854ed5cfae84aa401da2  samples/valid/aborted.json
25f129db1451f765d81cae945d48ad4c4d2d5670e588dede57250984238b3e56  samples/valid/completed_with_load_aria_report.json
3488eafc7718d9a8151219d69c1117e4c4bb277cf05f89a195fabef031952d9b  samples/valid/minimal_completed.json
```
