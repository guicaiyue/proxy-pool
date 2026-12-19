import {
  createContext,
  useContext,
  useId,
  useMemo,
  useState,
  type HTMLAttributes,
  type KeyboardEvent,
  type ReactNode,
} from 'react';
import { cn } from '../lib/cn';
import { focusRing } from '../lib/styles';

type TabsOrientation = 'horizontal' | 'vertical';

interface TabsContextValue {
  value: string;
  setValue: (value: string) => void;
  baseId: string;
  orientation: TabsOrientation;
}

const TabsContext = createContext<TabsContextValue | null>(null);

function useTabsContext(): TabsContextValue {
  const ctx = useContext(TabsContext);
  if (!ctx) throw new Error('TabsList/TabsTrigger/TabsContent must be rendered inside <Tabs>');
  return ctx;
}

export interface TabsProps extends Omit<HTMLAttributes<HTMLDivElement>, 'onChange' | 'defaultValue'> {
  value?: string;
  defaultValue?: string;
  onValueChange?: (value: string) => void;
  orientation?: TabsOrientation;
  children: ReactNode;
}

/** Controlled or uncontrolled tabs; selection state can live in URL params. */
export function Tabs({
  value,
  defaultValue = '',
  onValueChange,
  orientation = 'horizontal',
  className,
  children,
  ...rest
}: TabsProps) {
  const [uncontrolled, setUncontrolled] = useState(defaultValue);
  const isControlled = value !== undefined;
  const current = isControlled ? value : uncontrolled;
  const baseId = useId();

  const ctx = useMemo<TabsContextValue>(
    () => ({
      value: current,
      setValue: (next: string) => {
        if (!isControlled) setUncontrolled(next);
        onValueChange?.(next);
      },
      baseId,
      orientation,
    }),
    [current, isControlled, onValueChange, baseId, orientation],
  );

  return (
    <TabsContext.Provider value={ctx}>
      <div
        className={cn(
          'flex flex-col gap-3',
          orientation === 'vertical' && 'flex-row items-start gap-4',
          className,
        )}
        {...rest}
      >
        {children}
      </div>
    </TabsContext.Provider>
  );
}

export interface TabsListProps extends HTMLAttributes<HTMLDivElement> {
  children: ReactNode;
}

export function TabsList({ className, children, ...rest }: TabsListProps) {
  const { orientation } = useTabsContext();
  return (
    <div
      role="tablist"
      aria-orientation={orientation}
      className={cn(
        'flex gap-1',
        orientation === 'horizontal'
          ? 'items-center overflow-x-auto border-b border-border'
          : 'flex-col items-stretch border-r border-border pr-2',
        className,
      )}
      {...rest}
    >
      {children}
    </div>
  );
}

export interface TabsTriggerProps extends Omit<HTMLAttributes<HTMLButtonElement>, 'onClick'> {
  value: string;
  disabled?: boolean;
  children: ReactNode;
}

export function TabsTrigger({ value, disabled = false, className, children, ...rest }: TabsTriggerProps) {
  const ctx = useTabsContext();
  const selected = ctx.value === value;

  function handleKeyDown(event: KeyboardEvent<HTMLButtonElement>): void {
    const keys =
      ctx.orientation === 'vertical'
        ? ['ArrowUp', 'ArrowDown']
        : ['ArrowLeft', 'ArrowRight'];
    const isNext = event.key === keys[1];
    const isPrev = event.key === keys[0];
    if (!isNext && !isPrev && event.key !== 'Home' && event.key !== 'End') return;
    const tablist = event.currentTarget.closest('[role="tablist"]');
    if (!tablist) return;
    const tabs = Array.from(tablist.querySelectorAll<HTMLButtonElement>('[role="tab"]:not([disabled])'));
    if (tabs.length === 0) return;
    event.preventDefault();
    const currentIndex = tabs.indexOf(event.currentTarget);
    let nextIndex = currentIndex;
    if (event.key === 'Home') nextIndex = 0;
    else if (event.key === 'End') nextIndex = tabs.length - 1;
    else if (isNext) nextIndex = (currentIndex + 1) % tabs.length;
    else nextIndex = (currentIndex - 1 + tabs.length) % tabs.length;
    const next = tabs[nextIndex];
    if (next) {
      next.focus();
      const nextValue = next.getAttribute('data-value');
      if (nextValue !== null) ctx.setValue(nextValue);
    }
  }

  return (
    <button
      type="button"
      role="tab"
      id={`${ctx.baseId}-tab-${value}`}
      data-value={value}
      data-state={selected ? 'active' : 'inactive'}
      aria-selected={selected}
      aria-controls={`${ctx.baseId}-panel-${value}`}
      tabIndex={selected ? 0 : -1}
      disabled={disabled}
      onClick={() => ctx.setValue(value)}
      onKeyDown={handleKeyDown}
      className={cn(
        'inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap px-3 py-1.5 text-sm font-medium text-text-muted transition-colors hover:text-text',
        'border-transparent data-[state=active]:text-text disabled:pointer-events-none disabled:opacity-50',
        ctx.orientation === 'horizontal'
          ? '-mb-px border-b-2 data-[state=active]:border-primary'
          : 'border-l-2 data-[state=active]:border-primary',
        focusRing,
        className,
      )}
      {...rest}
    >
      {children}
    </button>
  );
}

export interface TabsContentProps extends HTMLAttributes<HTMLDivElement> {
  value: string;
  /** Keep the panel mounted (hidden) even when inactive. */
  forceMount?: boolean;
  children: ReactNode;
}

export function TabsContent({ value, forceMount = false, className, children, ...rest }: TabsContentProps) {
  const ctx = useTabsContext();
  const selected = ctx.value === value;
  if (!selected && !forceMount) return null;
  return (
    <div
      role="tabpanel"
      id={`${ctx.baseId}-panel-${value}`}
      aria-labelledby={`${ctx.baseId}-tab-${value}`}
      hidden={!selected}
      tabIndex={0}
      className={cn('outline-none', className)}
      {...rest}
    >
      {children}
    </div>
  );
}
