import { useState } from 'react';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../index';

function ControlledTabs() {
  const [value, setValue] = useState('overview');
  return (
    <Tabs value={value} onValueChange={setValue}>
      <TabsList aria-label="视图">
        <TabsTrigger value="overview">概览</TabsTrigger>
        <TabsTrigger value="nodes">节点</TabsTrigger>
        <TabsTrigger value="disabled" disabled>
          已禁用
        </TabsTrigger>
      </TabsList>
      <TabsContent value="overview">概览面板</TabsContent>
      <TabsContent value="nodes">节点面板</TabsContent>
      <TabsContent value="disabled">禁用面板</TabsContent>
    </Tabs>
  );
}

describe('Tabs', () => {
  it('selects tabs on click and exposes tab/tabpanel semantics', async () => {
    render(<ControlledTabs />);
    const overview = screen.getByRole('tab', { name: '概览' });
    const nodes = screen.getByRole('tab', { name: '节点' });
    expect(overview).toHaveAttribute('aria-selected', 'true');
    expect(nodes).toHaveAttribute('aria-selected', 'false');
    expect(screen.getByRole('tabpanel', { name: '概览' })).toHaveTextContent('概览面板');

    await userEvent.click(nodes);
    expect(nodes).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByRole('tabpanel', { name: '节点' })).toHaveTextContent('节点面板');
    expect(screen.queryByText('概览面板')).toBeNull();
  });

  it('skips disabled tabs during keyboard navigation', async () => {
    render(<ControlledTabs />);
    const overview = screen.getByRole('tab', { name: '概览' });
    overview.focus();
    await userEvent.keyboard('{ArrowRight}');
    expect(screen.getByRole('tab', { name: '节点' })).toHaveAttribute('aria-selected', 'true');
    await userEvent.keyboard('{ArrowRight}');
    // "已禁用" is skipped and selection wraps back to 概览.
    expect(screen.getByRole('tab', { name: '概览' })).toHaveAttribute('aria-selected', 'true');
    await userEvent.keyboard('{End}');
    expect(screen.getByRole('tab', { name: '节点' })).toHaveAttribute('aria-selected', 'true');
    await userEvent.keyboard('{Home}');
    expect(screen.getByRole('tab', { name: '概览' })).toHaveAttribute('aria-selected', 'true');
  });

  it('supports uncontrolled defaultValue and vertical orientation', () => {
    render(
      <Tabs defaultValue="b" orientation="vertical">
        <TabsList>
          <TabsTrigger value="a">A</TabsTrigger>
          <TabsTrigger value="b">B</TabsTrigger>
        </TabsList>
        <TabsContent value="a">a-panel</TabsContent>
        <TabsContent value="b">b-panel</TabsContent>
      </Tabs>,
    );
    expect(screen.getByRole('tab', { name: 'B' })).toHaveAttribute('aria-selected', 'true');
    expect(screen.getByText('b-panel')).toBeInTheDocument();
    expect(screen.getByRole('tablist')).toHaveAttribute('aria-orientation', 'vertical');
  });
});
