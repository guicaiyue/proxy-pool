import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { Badge, StatusBadge } from '../index';

describe('Badge', () => {
  it('renders tone + variant classes and optional dot', () => {
    const { container } = render(
      <Badge tone="success" variant="outline" dot>
        正常
      </Badge>,
    );
    const badge = screen.getByText('正常');
    expect(badge.className).toContain('text-success');
    expect(badge.className).toContain('border-success/50');
    expect(container.querySelector('.bg-current')).not.toBeNull();
  });
});

describe('StatusBadge', () => {
  it.each([
    ['healthy', '健康'],
    ['degraded', '降级'],
    ['down', '不可用'],
    ['unknown', '未知'],
  ] as const)('maps health %s to a labeled badge', (status, label) => {
    render(<StatusBadge status={status} />);
    const badge = screen.getByText(label);
    expect(badge).toHaveAttribute('data-status', status);
  });

  it('accepts a generic tone and custom label', () => {
    render(<StatusBadge status="healthy" tone="info" label="同步中" />);
    const badge = screen.getByText('同步中');
    expect(badge.className).toContain('text-info');
  });
});
