import { act, fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { Tooltip } from '../index';

describe('Tooltip', () => {
  it('shows on hover and hides on unhover', async () => {
    render(
      <Tooltip content="端口范围" delayMs={0}>
        <button type="button">帮助</button>
      </Tooltip>,
    );
    const trigger = screen.getByRole('button', { name: '帮助' });
    expect(screen.queryByRole('tooltip')).toBeNull();

    await userEvent.hover(trigger);
    const tooltip = await screen.findByRole('tooltip');
    expect(tooltip).toHaveTextContent('端口范围');
    expect(tooltip).toHaveStyle({ left: '0px' });

    await userEvent.unhover(trigger);
    expect(screen.queryByRole('tooltip')).toBeNull();
  });

  it('shows on focus and hides on blurred focus or Escape', () => {
    render(
      <Tooltip content="说明" delayMs={0}>
        <button type="button">触发</button>
      </Tooltip>,
    );
    const trigger = screen.getByRole('button', { name: '触发' });
    fireEvent.focus(trigger);
    expect(screen.getByRole('tooltip')).toHaveTextContent('说明');
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByRole('tooltip')).toBeNull();

    fireEvent.focus(trigger);
    expect(screen.getByRole('tooltip')).toBeInTheDocument();
    fireEvent.blur(trigger);
    expect(screen.queryByRole('tooltip')).toBeNull();
  });

  it('respects the open delay', () => {
    vi.useFakeTimers();
    try {
      render(
        <Tooltip content="延迟" delayMs={200}>
          <button type="button">延迟触发</button>
        </Tooltip>,
      );
      const trigger = screen.getByRole('button', { name: '延迟触发' });
      fireEvent.mouseEnter(trigger);
      expect(screen.queryByRole('tooltip')).toBeNull();
      act(() => {
        vi.advanceTimersByTime(250);
      });
      expect(screen.getByRole('tooltip')).toHaveTextContent('延迟');
    } finally {
      vi.useRealTimers();
    }
  });
});
