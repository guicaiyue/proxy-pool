import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { CopyButton } from '../index';

const originalExecCommand = document.execCommand;

function setClipboard(value: { writeText: (text: string) => Promise<void> } | undefined): void {
  Object.defineProperty(navigator, 'clipboard', { configurable: true, value });
}

function setExecCommand(impl: ((commandId: string) => boolean) | undefined): void {
  Object.defineProperty(document, 'execCommand', { configurable: true, writable: true, value: impl });
}

afterEach(() => {
  setClipboard(undefined);
  Object.defineProperty(document, 'execCommand', {
    configurable: true,
    writable: true,
    value: originalExecCommand,
  });
});

describe('CopyButton', () => {
  it('uses navigator.clipboard when available and reports success', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    setClipboard({ writeText });
    const onCopied = vi.fn();
    render(<CopyButton value="token-123" label="复制 Token" onCopied={onCopied} />);
    await userEvent.click(screen.getByRole('button', { name: '复制 Token' }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: '复制 Token成功' })).toHaveAttribute('data-copy-status', 'copied');
    });
    expect(writeText).toHaveBeenCalledWith('token-123');
    expect(onCopied).toHaveBeenCalledWith(true);
    expect(screen.getByRole('status')).toHaveTextContent('已复制');
  });

  it('falls back to a hidden textarea + execCommand when clipboard API rejects', async () => {
    setClipboard({ writeText: vi.fn().mockRejectedValue(new Error('insecure context')) });
    let seenValue: string | undefined;
    let seenTextarea = false;
    setExecCommand((commandId) => {
      const textarea = document.querySelector('textarea');
      seenTextarea = textarea !== null;
      seenValue = textarea?.value;
      return commandId === 'copy' && seenTextarea;
    });

    const { container } = render(<CopyButton value="secret" label="复制" onCopied={vi.fn()} />);
    await userEvent.click(screen.getByRole('button', { name: '复制' }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: '复制成功' })).toHaveAttribute('data-copy-status', 'copied');
    });
    expect(seenValue).toBe('secret');
    // The temporary textarea must be removed after copying.
    expect(container.querySelector('textarea')).toBeNull();
    expect(document.querySelector('textarea')).toBeNull();
  });

  it('shows a failure hint when both clipboard paths fail', async () => {
    setClipboard({ writeText: vi.fn().mockRejectedValue(new Error('denied')) });
    setExecCommand(() => false);
    const onCopied = vi.fn();
    render(<CopyButton value="secret" label="复制" showLabel onCopied={onCopied} />);
    await userEvent.click(screen.getByRole('button', { name: '复制' }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: '复制失败' })).toHaveAttribute('data-copy-status', 'failed');
    });
    expect(onCopied).toHaveBeenCalledWith(false);
    expect(screen.getByRole('status')).toHaveTextContent('复制失败，请手动复制');
  });

  it('handles a missing clipboard API in a plain-HTTP context', async () => {
    setClipboard(undefined);
    setExecCommand(() => true);
    render(<CopyButton value="plain-http" label="复制" />);
    await userEvent.click(screen.getByRole('button', { name: '复制' }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: '复制成功' })).toBeInTheDocument();
    });
  });
});
