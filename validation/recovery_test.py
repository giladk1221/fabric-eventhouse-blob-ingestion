"""Fabric test only: use isolated empty destination tables and a known ready prefix.

Include the reference runtime and CONFIG, then run this cell via a workspace-
identity Notebook activity. It deliberately fails AFTER all requests are recorded.
Next run the normal ingestion notebook with exactly the same configuration.
Expect VERIFIED with sdk_submissions=0 and recovered_files equal to the batch size.
A third run should return ALREADY_VERIFIED with sdk_submissions=0.
"""
def interrupt_after_submission(metrics):
    print({'expected_test_interruption':True,'submitted_files':metrics['sdk_submissions']})
    raise RuntimeError('EXPECTED_TEST_INTERRUPTION_AFTER_ALL_SUBMISSIONS')

run_ingestion(CONFIG,after_submit=interrupt_after_submission)
