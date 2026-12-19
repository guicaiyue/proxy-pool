import { createFileRoute } from '@tanstack/react-router';
import { z } from 'zod';
import { lazyPage } from '../app/lazy-page';

const loginSearchSchema = z.object({
  // Internal path to return to after a successful login. Never carries a token.
  redirect: z.string().optional(),
});

const LoginPage = lazyPage(() => import('../features/auth'), 'LoginPage');

export const Route = createFileRoute('/login')({
  validateSearch: (search): z.infer<typeof loginSearchSchema> => loginSearchSchema.parse(search),
  component: LoginPage,
});
