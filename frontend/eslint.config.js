import base from './packages/config/eslint/base.js';
import boundaries from './packages/config/eslint/boundaries.js';
import react from './packages/config/eslint/react.js';

export default [...base, ...react, ...boundaries];
