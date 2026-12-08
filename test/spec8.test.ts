import { specSuite } from './spec-suite.js';

// The shared suite at spec 8, the version a World without the fence mints:
// the backwards-compatible contract stays in scope.
specSuite(8, 8);
