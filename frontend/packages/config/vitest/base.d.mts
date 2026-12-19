export declare const baseTestConfig: {
  environment: 'node';
  clearMocks: boolean;
  restoreMocks: boolean;
  mockReset: boolean;
  testTimeout: number;
};

export declare function createTestConfig<T extends Record<string, unknown>>(
  overrides?: T,
): {
  environment: 'node';
  clearMocks: boolean;
  restoreMocks: boolean;
  mockReset: boolean;
  testTimeout: number;
} & T;
