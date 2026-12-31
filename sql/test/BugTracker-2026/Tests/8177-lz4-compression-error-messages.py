
from test_compression_error_messages import verify_streamcat_error




verify_streamcat_error('banana.lz4', b'ERROR_frameType_unknown')
