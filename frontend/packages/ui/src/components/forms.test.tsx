import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createRef } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { Checkbox, FormField, Input, Select, Switch, Textarea } from '../index';

describe('Input / Textarea', () => {
  it('sets aria-invalid and error border when invalid', () => {
    render(<Input invalid placeholder="主机" />);
    const input = screen.getByPlaceholderText('主机');
    expect(input).toHaveAttribute('aria-invalid', 'true');
    expect(input.className).toContain('border-danger');
  });

  it('does not mark aria-invalid when valid and forwards refs', () => {
    const ref = createRef<HTMLInputElement>();
    render(<Input ref={ref} placeholder="端口" />);
    const input = screen.getByPlaceholderText('端口');
    expect(input).not.toHaveAttribute('aria-invalid');
    expect(ref.current).toBe(input);
  });

  it('Textarea supports invalid and custom rows', () => {
    render(<Textarea invalid rows={5} aria-label="备注" />);
    const textarea = screen.getByLabelText('备注');
    expect(textarea).toHaveAttribute('aria-invalid', 'true');
    expect(textarea).toHaveAttribute('rows', '5');
  });
});

describe('Select', () => {
  it('renders options, placeholder and handles change', async () => {
    const onChange = vi.fn();
    render(
      <Select
        aria-label="模式"
        placeholder="请选择"
        defaultValue=""
        options={[
          { value: 'random', label: '随机' },
          { value: 'sticky', label: '粘性' },
        ]}
        onChange={onChange}
      />,
    );
    const select = screen.getByLabelText('模式');
    expect(screen.getByRole('option', { name: '请选择' })).toBeDisabled();
    await userEvent.selectOptions(select, 'sticky');
    expect(select).toHaveValue('sticky');
    expect(onChange).toHaveBeenCalledTimes(1);
  });

  it('marks invalid state', () => {
    render(<Select aria-label="模式" invalid options={[]} />);
    expect(screen.getByLabelText('模式')).toHaveAttribute('aria-invalid', 'true');
  });
});

describe('Checkbox', () => {
  it('toggles with its label and supports indeterminate', async () => {
    render(<Checkbox label="启用" description="说明文字" indeterminate />);
    const checkbox = screen.getByRole('checkbox', { name: /启用/ });
    expect(checkbox).not.toBeChecked();
    expect((checkbox as HTMLInputElement).indeterminate).toBe(true);
    await userEvent.click(screen.getByText('启用'));
    expect(checkbox).toBeChecked();
  });

  it('renders a bare input when no label is given', () => {
    render(<Checkbox aria-label="全选" />);
    expect(screen.getByRole('checkbox', { name: '全选' })).toBeInTheDocument();
  });
});

describe('Switch', () => {
  it('is an accessible role=switch checkbox that toggles uncontrolled', async () => {
    const onCheckedChange = vi.fn();
    render(<Switch label="自动刷新" onCheckedChange={onCheckedChange} />);
    const toggle = screen.getByRole('switch', { name: '自动刷新' });
    expect(toggle).not.toBeChecked();
    await userEvent.click(toggle);
    expect(toggle).toBeChecked();
    expect(onCheckedChange).toHaveBeenLastCalledWith(true);
    await userEvent.click(screen.getByText('自动刷新'));
    expect(toggle).not.toBeChecked();
    expect(onCheckedChange).toHaveBeenLastCalledWith(false);
  });

  it('supports controlled usage without mutating itself', async () => {
    const onCheckedChange = vi.fn();
    render(<Switch aria-label="开关" checked={false} onCheckedChange={onCheckedChange} />);
    const toggle = screen.getByRole('switch', { name: '开关' });
    await userEvent.click(toggle);
    expect(onCheckedChange).toHaveBeenCalledWith(true);
    expect(toggle).not.toBeChecked();
  });
});

describe('FormField', () => {
  it('links the label, shows hint and switches to error with role=alert', () => {
    const { rerender } = render(
      <FormField label="地址" htmlFor="addr" hint="支持域名">
        <Input id="addr" />
      </FormField>,
    );
    expect(screen.getByLabelText('地址')).toBeInTheDocument();
    expect(screen.getByText('支持域名')).toBeInTheDocument();

    rerender(
      <FormField label="地址" htmlFor="addr" hint="支持域名" error="不能为空">
        <Input id="addr" invalid />
      </FormField>,
    );
    expect(screen.getByRole('alert')).toHaveTextContent('不能为空');
    expect(screen.queryByText('支持域名')).toBeNull();
  });

  it('marks required fields for visual users', () => {
    render(
      <FormField label="用户名" htmlFor="u" required>
        <Input id="u" />
      </FormField>,
    );
    expect(screen.getByText('*')).toHaveAttribute('aria-hidden', 'true');
  });
});
