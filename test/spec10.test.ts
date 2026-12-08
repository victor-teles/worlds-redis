import { specSuite } from './spec-suite.js';

// The shared suite at the World's default, with WORKFLOW_SPEC_VERSION unset:
// spec 10, the single orchestrator with rate limits.
specSuite(undefined, 10);
