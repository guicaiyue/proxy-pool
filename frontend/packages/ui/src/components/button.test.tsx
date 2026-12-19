import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { Button, IconButton, Spinner } from '../index';

describe('Button', () => {
  it('renders children, defaults to type=button and handles clicks', async () => {
    const onClick = vi.fn();
    render(<Button onClick={onClick}>保存</Button>);
    const button = screen.getByRole('button', { name: '保存' });
    expect(button).toHaveAttribute('type', 'button');
    await userEvent.click(button);
    expect(onClick).toHaveBeenCalledTimes(1);
  });

  it('disables itself and shows a spinner while loading', async () => {
    const onClick = vi.fn();
    render(
      <Button loading loadingText="保存中…" onClick={onClick}>
        保存
      </Button>,
    );
    const button = screen.getByRole('button', { name: '保存中…' });
    expect(button).toBeDisabled();
    expect(button).toHaveAttribute('aria-busy', 'true');
    expect(button.querySelector('svg[aria-hidden="true"]')).not.toBeNull();
    await userEvent.click(button);
    expect(onClick).not.toHaveBeenCalled();
  });

  it('honours an explicit disabled state and variant classes', () => {
    render(
      <Button disabled variant="danger" size="sm">
        删除
      </Button>,
    );
    const button = screen.getByRole('button', { name: '删除' });
    expect(button).toBeDisabled();
    expect(button.className).toContain('bg-danger');
  });

  it('IconButton exposes its label and Spinner is decorative', async () => {
    const onClick = vi.fn();
    render(<IconButton label="刷新" variant="outline" onClick={onClick}><span>⟳</span></IconButton>);
    const button = screen.getByRole('button', { name: '刷新' });
    await userEvent.click(button);
    expect(onClick).toHaveBeenCalledTimes(1);

    const { container } = render(<Spinner />);
    expect(container.querySelector('svg')).toHaveAttribute('aria-hidden', 'true');
  });
});
