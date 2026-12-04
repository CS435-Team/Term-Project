# ismn_example/

A small sample download from the International Soil Moisture Network (ISMN), kept as a
reference for the file layout the pipelines read. It is not the project's data set: the
full regional extracts are not in the repo.

| Item | What it is |
| --- | --- |
| `SNOTEL/`, `USCRN/` | `NETWORK/STATION/*.stm` measurement files and `*_static_variables.csv` |
| `Data_separate_files_header_*.zip` | the same sample as downloaded |
| `ISMN_qualityflags_description.txt`, `ISMN_network_flags_descriptions.csv` | meaning of the quality flags |
| `ISMN_sensor_list.csv` | sensors per station |
| `Metadata.json`, `Readme.txt` | ISMN's own description and terms |
| `ismn_reference.bibtex` | citations ISMN asks users to include |
