# Pipeline Notes

## SMDC
### 2026/12/08

- When running pid 1055 execution plan 1 one file was not found, error:
  ```
  HTTPError: 404 Client Error: Not Found for url: https://mast.stsci.edu/search/roman/api/v0.1/retrieve_product?product_name=r0105501001001004005_0006_wfi02_f146_cal.asdf
  ```
- Similar issue as above, but when retrieving the file from the S3 (failed authentification? ):
  ```
  ClientResponseError: 403, message='Forbidden', url='https://roman-hlpp-arch-stor-l2-ops.s3.us-east-1.amazonaws.com/science_wfi_level_2/r0105501001001012001_0005_wfi02_f146_cal.asdf
  ```


## Local