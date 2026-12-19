import { useState } from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { AlertDialog, Button, ConfirmDialog, Dialog, Drawer } from '../index';

function DialogHarness({
  closeOnOverlayClick = true,
  hideCloseButton = false,
}: {
  closeOnOverlayClick?: boolean;
  hideCloseButton?: boolean;
}) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <button type="button" onClick={() => setOpen(true)}>
        打开弹窗
      </button>
      <Dialog
        open={open}
        onOpenChange={setOpen}
        title="节点详情"
        description="查看节点信息"
        closeOnOverlayClick={closeOnOverlayClick}
        hideCloseButton={hideCloseButton}
        footer={<Button>保存</Button>}
      >
        <p>弹窗内容</p>
      </Dialog>
    </>
  );
}

describe('Dialog', () => {
  it('opens as a labelled modal, closes on Escape and restores focus', async () => {
    render(<DialogHarness />);
    const trigger = screen.getByRole('button', { name: '打开弹窗' });
    await userEvent.click(trigger);

    const dialog = screen.getByRole('dialog', { name: '节点详情' });
    expect(dialog).toHaveAttribute('aria-modal', 'true');
    expect(dialog).toHaveAccessibleDescription('查看节点信息');
    expect(screen.getByText('弹窗内容')).toBeInTheDocument();
    expect(dialog).toHaveFocus();

    await userEvent.keyboard('{Escape}');
    expect(screen.queryByRole('dialog')).toBeNull();
    await waitFor(() => expect(trigger).toHaveFocus());
  });

  it('closes from the close button and from the overlay', async () => {
    render(<DialogHarness />);
    await userEvent.click(screen.getByRole('button', { name: '打开弹窗' }));
    await userEvent.click(screen.getByRole('button', { name: '关闭' }));
    expect(screen.queryByRole('dialog')).toBeNull();

    await userEvent.click(screen.getByRole('button', { name: '打开弹窗' }));
    const overlay = document.querySelector('[data-modal-overlay]');
    expect(overlay).not.toBeNull();
    fireEvent.mouseDown(overlay as Element);
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('keeps the dialog open on overlay click when disabled', async () => {
    render(<DialogHarness closeOnOverlayClick={false} hideCloseButton />);
    await userEvent.click(screen.getByRole('button', { name: '打开弹窗' }));
    expect(screen.queryByRole('button', { name: '关闭' })).toBeNull();
    fireEvent.mouseDown(document.querySelector('[data-modal-overlay]') as Element);
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });
});

describe('AlertDialog', () => {
  it('focuses cancel by default and forwards confirm/cancel', async () => {
    const onConfirm = vi.fn();
    const onCancel = vi.fn();
    const onOpenChange = vi.fn();
    render(
      <AlertDialog
        open
        onOpenChange={onOpenChange}
        title="删除条目"
        description="此操作不可撤销"
        onConfirm={onConfirm}
        onCancel={onCancel}
      />,
    );
    const dialog = screen.getByRole('alertdialog', { name: '删除条目' });
    expect(dialog).toHaveAccessibleDescription('此操作不可撤销');

    const cancel = screen.getByRole('button', { name: '取消' });
    expect(cancel).toHaveFocus();

    await userEvent.click(screen.getByRole('button', { name: '确认' }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(onOpenChange).not.toHaveBeenCalled();

    await userEvent.click(cancel);
    expect(onCancel).toHaveBeenCalledTimes(1);
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });

  it('disables both actions while loading', async () => {
    const onConfirm = vi.fn();
    const onOpenChange = vi.fn();
    render(
      <AlertDialog
        open
        loading
        variant="danger"
        onOpenChange={onOpenChange}
        title="删除"
        onConfirm={onConfirm}
      />,
    );
    expect(screen.getByRole('button', { name: '取消' })).toBeDisabled();
    const confirm = screen.getByRole('button', { name: '确认' });
    expect(confirm).toBeDisabled();
    expect(confirm).toHaveAttribute('aria-busy', 'true');
  });
});

describe('ConfirmDialog', () => {
  it('runs async confirm, shows busy state and closes on success', async () => {
    let resolveConfirm: () => void = () => {};
    const pending = new Promise<void>((resolve) => {
      resolveConfirm = resolve;
    });
    const onConfirm = vi.fn(() => pending);
    const onOpenChange = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={onOpenChange}
        title="确认操作"
        confirmLabel="执行"
        onConfirm={onConfirm}
      />,
    );
    await userEvent.click(screen.getByRole('button', { name: '执行' }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('button', { name: '执行' })).toHaveAttribute('aria-busy', 'true');
    resolveConfirm();
    await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false));
  });

  it('stays open and reports errors when confirm rejects', async () => {
    const onError = vi.fn();
    const onOpenChange = vi.fn();
    render(
      <ConfirmDialog
        open
        onOpenChange={onOpenChange}
        title="确认操作"
        confirmLabel="执行"
        onConfirm={() => Promise.reject(new Error('boom'))}
        onError={onError}
      />,
    );
    await userEvent.click(screen.getByRole('button', { name: '执行' }));
    await waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
    expect(onOpenChange).not.toHaveBeenCalled();
    expect(screen.getByRole('alertdialog')).toBeInTheDocument();
  });
});

describe('Drawer', () => {
  it('renders a full-height side dialog and closes on Escape', async () => {
    const onOpenChange = vi.fn();
    const { rerender } = render(
      <Drawer open onOpenChange={onOpenChange} title="端口详情" footer={<Button>应用</Button>}>
        <p>抽屉内容</p>
      </Drawer>,
    );
    const drawer = screen.getByRole('dialog', { name: '端口详情' });
    expect(drawer).toHaveAttribute('aria-modal', 'true');
    expect(screen.getByText('抽屉内容')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '应用' })).toBeInTheDocument();

    await userEvent.keyboard('{Escape}');
    expect(onOpenChange).toHaveBeenCalledWith(false);

    rerender(
      <Drawer open={false} onOpenChange={onOpenChange} title="端口详情">
        内容
      </Drawer>,
    );
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('closes when clicking the overlay', async () => {
    const onOpenChange = vi.fn();
    render(
      <Drawer open onOpenChange={onOpenChange} title="账号详情" side="left">
        抽屉内容
      </Drawer>,
    );
    fireEvent.mouseDown(document.querySelector('[data-modal-overlay]') as Element);
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });
});
