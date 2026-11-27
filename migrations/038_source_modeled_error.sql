-- Keep wire status truthful when a successful HTTP envelope contains an S3 Error.
ALTER TABLE source_backpressure ADD COLUMN last_error_code text
 CHECK(last_error_code IS NULL OR last_error_code IN
 ('SlowDown','InternalError','ServiceUnavailable','RequestTimeout','MalformedCompleteResponse','NativeCompleteError'));
