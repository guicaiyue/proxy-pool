import { Button, Input, Select, cn } from '@proxy-pool/ui';
import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type PointerEvent as ReactPointerEvent,
} from 'react';
import { LAND_DOTS } from './land-dots';
import {
  focusRotation,
  geoToVec,
  greatCircleArc,
  isValidLatLon,
  normalizeLongitude,
  parseLatLon,
  projectPoint,
  resolveNodePosition,
  unprojectSphere,
  unitVec,
  type LatLon,
  type Vec3,
} from './globe-math';
import {
  buildRoutePaths,
  type CatalogSnapshot,
  type GlobeNode,
} from './model';
import { Card } from './ui';

const RAD = Math.PI / 180;
const ORIGIN_STORAGE_KEY = 'mpool_origin';
const EMPTY_ENTRIES: CatalogSnapshot['entries'] = [];
const EMPTY_CHAINS: CatalogSnapshot['chains'] = [];
const LAND_VECTORS: Vec3[] = LAND_DOTS.map(([lon, lat]) => geoToVec([lat, lon]));

interface ResolvedNode {
  node: GlobeNode;
  position: ReturnType<typeof resolveNodePosition>;
  vec: Vec3 | null;
  estimated: boolean;
}

interface Camera {
  yaw: number;
  pitch: number;
  cx: number;
  cy: number;
  radius: number;
  width: number;
  height: number;
}

interface DrawData {
  nodes: ResolvedNode[];
  originVec: Vec3 | null;
  routeVecs: Vec3[] | null;
  selectedKey: string | null;
}

interface DragState {
  x: number;
  y: number;
  yaw: number;
  pitch: number;
  moved: boolean;
}

interface Hit {
  x: number;
  y: number;
  key: string;
}

export interface NodeGlobeProps {
  nodes: readonly GlobeNode[];
  entries?: CatalogSnapshot['entries'];
  chains?: CatalogSnapshot['chains'];
  loading?: boolean;
  unavailable?: boolean;
}

function readStoredOrigin(): LatLon | null {
  try {
    if (typeof localStorage === 'undefined') return null;
    const raw = localStorage.getItem(ORIGIN_STORAGE_KEY);
    if (!raw) return null;
    const parsed: unknown = JSON.parse(raw);
    return isValidLatLon(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function formatLatLon(pair: LatLon): string {
  return `${pair[0]}, ${pair[1]}`;
}

function prefersReducedMotion(): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
    return false;
  }
  return window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}

/**
 * Orthographic node globe ported from the legacy panel's static/globe.js.
 *
 * Canvas rendering is best-effort: in environments without a 2D context
 * (jsdom) the component degrades to statistics, node/route selectors and the
 * origin form instead of throwing.
 */
export function NodeGlobe({
  nodes,
  entries = EMPTY_ENTRIES,
  chains = EMPTY_CHAINS,
  loading = false,
  unavailable = false,
}: NodeGlobeProps) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const ctxRef = useRef<CanvasRenderingContext2D | null>(null);
  const [canvasState, setCanvasState] = useState<'pending' | 'ready' | 'unsupported'>(
    'pending',
  );
  const canvasReady = canvasState === 'ready';

  const cameraRef = useRef<Camera>({
    yaw: 108 * RAD,
    pitch: 24 * RAD,
    cx: 0,
    cy: 0,
    radius: 0,
    width: 0,
    height: 0,
  });
  const hitsRef = useRef<Hit[]>([]);
  const dragRef = useRef<DragState | null>(null);
  const hoveredRef = useRef<string | null>(null);
  const frameRef = useRef<number | null>(null);
  const animationRef = useRef<{ started: number; route: Vec3[] } | null>(null);
  const progressRef = useRef<number | null>(null);
  const autoPlayRef = useRef(false);
  const reducedMotionRef = useRef(false);
  const drawDataRef = useRef<DrawData>({
    nodes: [],
    originVec: null,
    routeVecs: null,
    selectedKey: null,
  });

  const [selectedState, setSelectedState] = useState<string | null>(null);
  const [routeIndex, setRouteIndex] = useState(0);
  const [origin, setOrigin] = useState<LatLon | null>(() => readStoredOrigin());
  const [originInput, setOriginInput] = useState<string>(() => {
    const stored = readStoredOrigin();
    return stored ? formatLatLon(stored) : '';
  });
  const [note, setNote] = useState<string>(() =>
    readStoredOrigin()
      ? '机器起点已设置 · 仅保存在此浏览器'
      : '设置起点后可播放往返动画，仅保存在此浏览器。',
  );
  const [placing, setPlacing] = useState(false);
  const [phase, setPhase] = useState('');

  const resolved = useMemo<ResolvedNode[]>(
    () =>
      nodes.map((node) => {
        const position = resolveNodePosition(node);
        return {
          node,
          position,
          vec: position ? geoToVec(position.coord) : null,
          estimated: position?.estimated ?? false,
        };
      }),
    [nodes],
  );
  const resolvedByKey = useMemo(
    () => new Map(resolved.map((item) => [item.node.key, item])),
    [resolved],
  );

  const fallbackSelectedKey = useMemo(() => {
    if (resolved.length === 0) return null;
    const firstLocated = resolved.find((item) => item.position !== null);
    return (firstLocated ?? resolved[0]).node.key;
  }, [resolved]);
  const selectedKey =
    selectedState && resolvedByKey.has(selectedState)
      ? selectedState
      : fallbackSelectedKey;
  const selected = selectedKey ? (resolvedByKey.get(selectedKey) ?? null) : null;
  const paths = useMemo(
    () => buildRoutePaths(selectedKey, entries, chains),
    [selectedKey, entries, chains],
  );
  const activeRouteIndex =
    paths.length === 0 ? 0 : Math.min(routeIndex, paths.length - 1);
  const activePath = paths[activeRouteIndex] ?? null;
  const routeKeys = useMemo(
    () => activePath?.keys ?? (selectedKey ? [selectedKey] : []),
    [activePath, selectedKey],
  );

  const routeVecs = useMemo<Vec3[] | null>(() => {
    if (!origin) return null;
    const vecs: Vec3[] = [geoToVec(origin)];
    for (const key of routeKeys) {
      const item = resolvedByKey.get(key);
      if (!item?.vec) return null;
      vecs.push(item.vec);
    }
    return vecs;
  }, [origin, routeKeys, resolvedByKey]);

  const routeText = useMemo(() => {
    if (!selectedKey) return '';
    const labels = routeKeys.map((key) => {
      const item = resolvedByKey.get(key);
      const name = item?.node.name ?? key;
      return item?.estimated ? `${name}（估）` : name;
    });
    const missing: string[] = [];
    for (const key of routeKeys) {
      const item = resolvedByKey.get(key);
      if (!item?.position) missing.push(item?.node.name ?? key);
    }
    return (
      ['机器', ...labels].join(' → ') +
      (missing.length > 0
        ? ` · 缺少位置：${missing.join('、')}`
        : ' · 原路返回')
    );
  }, [selectedKey, routeKeys, resolvedByKey]);

  const counts = useMemo(() => {
    const located = resolved.filter((item) => item.position);
    const estimated = located.filter((item) => item.position?.estimated).length;
    return {
      total: resolved.length,
      located: located.length,
      estimated,
      measured: located.length - estimated,
      unlocated: resolved.length - located.length,
    };
  }, [resolved]);

  const countText =
    loading && resolved.length === 0
      ? '正在读取节点…'
      : unavailable && resolved.length === 0
        ? '节点数据不可用'
        : `已定位 ${counts.located} / ${counts.total}` +
          (counts.estimated > 0
            ? `（实测 ${counts.measured} · 按地区估算 ${counts.estimated}）`
            : '') +
          ` · 未定位 ${counts.unlocated}`;

  const nodeOptions = useMemo(
    () =>
      resolved.map((item) => ({
        value: item.node.key,
        label:
          item.node.name +
          (item.node.disabled ? ' · 停用' : '') +
          (item.position ? (item.estimated ? ' · 估算' : '') : ' · 未定位'),
      })),
    [resolved],
  );
  const pathOptions = useMemo(
    () => paths.map((path, index) => ({ value: String(index), label: path.label })),
    [paths],
  );

  const draw = useCallback(() => {
    const canvas = canvasRef.current;
    const ctx = ctxRef.current;
    const cam = cameraRef.current;
    if (!canvas || !ctx || cam.radius <= 0) return;
    const style = getComputedStyle(canvas);
    const color = (name: string, fallback: string) =>
      style.getPropertyValue(name).trim() || fallback;
    const ink = color('--pp-color-text', '#e7edf4');
    const sea = color('--pp-color-surface', '#161d26');
    const sea2 = color('--pp-color-surface-muted', '#1f2834');
    const line = color('--pp-color-border', '#2c3a4a');
    const lineStrong = color('--pp-color-border-strong', '#405166');
    const accent = color('--pp-color-primary', '#6ea8ff');

    const project = (v: Vec3) =>
      projectPoint(v, cam.yaw, cam.pitch, cam.cx, cam.cy, cam.radius);
    const circle = (
      x: number,
      y: number,
      r: number,
      fill: string | CanvasGradient,
    ) => {
      ctx.beginPath();
      ctx.arc(x, y, r, 0, 2 * Math.PI);
      ctx.fillStyle = fill;
      ctx.fill();
    };

    ctx.clearRect(0, 0, cam.width, cam.height);
    const shade = ctx.createRadialGradient(
      cam.cx - cam.radius * 0.32,
      cam.cy - cam.radius * 0.45,
      0,
      cam.cx,
      cam.cy,
      cam.radius,
    );
    shade.addColorStop(0, sea);
    shade.addColorStop(0.82, sea2);
    shade.addColorStop(1, line);
    circle(cam.cx, cam.cy, cam.radius, shade);
    ctx.strokeStyle = lineStrong;
    ctx.lineWidth = 1;
    ctx.stroke();

    ctx.fillStyle = ink;
    const dotSize = cam.radius * 0.009;
    for (const vector of LAND_VECTORS) {
      const projected = project(vector);
      if (projected.z <= 0) continue;
      ctx.globalAlpha = 0.16 + 0.36 * projected.z;
      ctx.fillRect(
        projected.x - dotSize / 2,
        projected.y - dotSize / 2,
        dotSize,
        dotSize,
      );
    }
    ctx.globalAlpha = 1;

    const data = drawDataRef.current;
    hitsRef.current = [];
    for (const item of data.nodes) {
      if (!item.vec) continue;
      const projected = project(item.vec);
      if (projected.z < 0) continue;
      hitsRef.current.push({
        x: projected.x,
        y: projected.y,
        key: item.node.key,
      });
      const isSelected = item.node.key === data.selectedKey;
      circle(projected.x, projected.y, isSelected ? 5 : 4, sea);
      circle(projected.x, projected.y, isSelected ? 3 : 2.6, isSelected ? accent : ink);
    }

    const route = data.routeVecs;
    if (route && route.length >= 2) {
      for (let i = 0; i < route.length - 1; i++) {
        ctx.beginPath();
        let visible = false;
        for (let j = 0; j <= 64; j++) {
          const point = project(greatCircleArc(route[i], route[i + 1], j / 64));
          if (
            point.z < 0 &&
            Math.hypot(point.x - cam.cx, point.y - cam.cy) < cam.radius
          ) {
            visible = false;
            continue;
          }
          if (visible) ctx.lineTo(point.x, point.y);
          else ctx.moveTo(point.x, point.y);
          visible = true;
        }
        ctx.strokeStyle = accent;
        ctx.lineWidth = 1.8;
        ctx.stroke();
      }
      for (const vector of route) {
        const projected = project(vector);
        if (projected.z < 0) continue;
        circle(projected.x, projected.y, 6, accent);
        circle(projected.x, projected.y, 3, sea);
      }
    }

    if (data.originVec) {
      const projected = project(data.originVec);
      if (projected.z >= 0) {
        ctx.fillStyle = accent;
        ctx.fillRect(projected.x - 5, projected.y - 5, 10, 10);
        ctx.font = 'bold 12px sans-serif';
        ctx.lineWidth = 3;
        ctx.strokeStyle = sea;
        ctx.strokeText('机器', projected.x - 12, projected.y + 22);
        ctx.fillStyle = accent;
        ctx.fillText('机器', projected.x - 12, projected.y + 22);
      }
    }

    const progress = progressRef.current;
    if (progress !== null && route && route.length >= 2) {
      const last = route.length - 1;
      const i = Math.min(last - 1, Math.floor(progress));
      const pulse = project(greatCircleArc(route[i], route[i + 1], progress - i));
      ctx.globalAlpha = 0.25;
      circle(pulse.x, pulse.y, 13, accent);
      ctx.globalAlpha = 1;
      circle(pulse.x, pulse.y, 6, sea);
      circle(pulse.x, pulse.y, 4, accent);
    }

  }, []);

  const cancelAnimation = useCallback(() => {
    if (frameRef.current !== null) {
      cancelAnimationFrame(frameRef.current);
      frameRef.current = null;
    }
    animationRef.current = null;
    progressRef.current = null;
  }, []);

  const stopAnimation = useCallback(() => {
    cancelAnimation();
    setPhase('');
  }, [cancelAnimation]);

  const startAnimation = useCallback(
    (route: Vec3[]) => {
      if (route.length < 2) return;
      cancelAnimation();
      animationRef.current = { started: performance.now(), route };
      progressRef.current = 0;
      const animate = (now: number) => {
        const anim = animationRef.current;
        if (!anim) return;
        const last = anim.route.length - 1;
        const time = Math.max(
          0,
          Math.min(2 * last, (now - anim.started) / 1150),
        );
        const pos = last - Math.abs(time - last);
        const i = Math.min(last - 1, Math.floor(pos));
        const traveling = unitVec(
          greatCircleArc(anim.route[i], anim.route[i + 1], pos - i),
        );
        const middle: [number, number, number] = [0, 0, 0];
        for (const point of anim.route) {
          middle[0] += point[0];
          middle[1] += point[1];
          middle[2] += point[2];
        }
        middle[0] /= anim.route.length;
        middle[1] /= anim.route.length;
        middle[2] /= anim.route.length;
        const rotation = focusRotation(
          unitVec([
            traveling[0] + middle[0] * 0.85,
            traveling[1] + middle[1] * 0.85,
            traveling[2] + middle[2] * 0.85,
          ]),
        );
        cameraRef.current.yaw = rotation.yaw;
        cameraRef.current.pitch = rotation.pitch;
        progressRef.current = pos;
        draw();
        setPhase(
          time === 2 * last ? '已返回机器' : time < last ? '去程' : '返程',
        );
        if (time < 2 * last) {
          frameRef.current = requestAnimationFrame(animate);
        } else {
          frameRef.current = null;
          animationRef.current = null;
          progressRef.current = null;
        }
      };
      frameRef.current = requestAnimationFrame(animate);
    },
    [draw, cancelAnimation],
  );

  const resizeCanvas = useCallback(() => {
    const canvas = canvasRef.current;
    const ctx = ctxRef.current;
    if (!canvas || !ctx) return;
    const rect = canvas.getBoundingClientRect();
    const width = canvas.clientWidth || rect.width;
    const height = canvas.clientHeight || rect.height;
    if (width <= 0 || height <= 0) return;
    const dpr = Math.min(
      typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1,
      2,
    );
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const cam = cameraRef.current;
    cam.width = width;
    cam.height = height;
    cam.cx = width / 2;
    cam.cy = height / 2;
    cam.radius = Math.min(cam.cx, cam.cy) * 0.84;
    draw();
  }, [draw]);

  // Acquire the 2D context, size the canvas and follow layout changes.
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    let ctx: CanvasRenderingContext2D | null = null;
    try {
      ctx = typeof canvas.getContext === 'function' ? canvas.getContext('2d') : null;
    } catch {
      ctx = null;
    }
    ctxRef.current = ctx;
    if (!ctx) {
      setCanvasState('unsupported');
      return;
    }
    setCanvasState('ready');
    resizeCanvas();
    let observer: ResizeObserver | null = null;
    if (typeof ResizeObserver !== 'undefined') {
      observer = new ResizeObserver(() => resizeCanvas());
      observer.observe(canvas);
    } else if (typeof window !== 'undefined') {
      window.addEventListener('resize', resizeCanvas);
    }
    return () => {
      if (observer) observer.disconnect();
      else if (typeof window !== 'undefined') {
        window.removeEventListener('resize', resizeCanvas);
      }
    };
  }, [resizeCanvas]);

  // Stop any pending animation on unmount.
  useEffect(
    () => () => {
      if (frameRef.current !== null) cancelAnimationFrame(frameRef.current);
    },
    [],
  );

  // Redraw on theme attribute changes (data-theme / class / inline tokens).
  useEffect(() => {
    if (typeof document === 'undefined' || typeof MutationObserver === 'undefined') {
      return;
    }
    const observer = new MutationObserver(() => draw());
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['data-theme', 'data-scheme', 'class', 'style'],
    });
    return () => observer.disconnect();
  }, [draw]);

  // Track prefers-reduced-motion (auto-play is disabled when set).
  useEffect(() => {
    reducedMotionRef.current = prefersReducedMotion();
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return;
    }
    const media = window.matchMedia('(prefers-reduced-motion: reduce)');
    const update = () => {
      reducedMotionRef.current = media.matches;
    };
    media.addEventListener('change', update);
    return () => media.removeEventListener('change', update);
  }, []);

  const routeSignature = `${selectedKey ?? ''}|${activeRouteIndex}|${
    origin ? `${origin[0]},${origin[1]}` : ''
  }`;

  // Push the latest render data into the draw ref, then repaint.
  useEffect(() => {
    drawDataRef.current = {
      nodes: resolved,
      originVec: origin ? geoToVec(origin) : null,
      routeVecs,
      selectedKey,
    };
    draw();
  }, [resolved, origin, routeVecs, selectedKey, draw]);

  // Repaint / auto-play when the selected route or origin changes.
  useEffect(() => {
    cancelAnimation();
    draw();
    if (autoPlayRef.current) {
      autoPlayRef.current = false;
      const vecs = drawDataRef.current.routeVecs;
      if (
        canvasReady &&
        !reducedMotionRef.current &&
        vecs &&
        vecs.length >= 2
      ) {
        startAnimation(vecs);
      }
    }
  }, [routeSignature, canvasReady, draw, startAnimation, cancelAnimation]);

  const focusOnVec = (vec: Vec3 | null) => {
    if (!vec) return;
    const rotation = focusRotation(vec);
    cameraRef.current.yaw = rotation.yaw;
    cameraRef.current.pitch = rotation.pitch;
  };

  const playRoute = () => {
    const vecs = drawDataRef.current.routeVecs;
    if (!canvasReady || !vecs || vecs.length < 2) return;
    autoPlayRef.current = false;
    startAnimation(vecs);
  };

  const selectNode = (key: string, focus: boolean, auto: boolean) => {
    const item = resolvedByKey.get(key);
    if (!item) return;
    stopAnimation();
    if (focus) focusOnVec(item.vec);
    autoPlayRef.current = auto;
    if (key === selectedKey) {
      autoPlayRef.current = false;
      draw();
      const vecs = drawDataRef.current.routeVecs;
      if (auto && canvasReady && !reducedMotionRef.current && vecs && vecs.length >= 2) {
        startAnimation(vecs);
      }
      return;
    }
    setSelectedState(key);
    setRouteIndex(0);
  };

  const commitOrigin = (pair: LatLon, message: string) => {
    stopAnimation();
    // Keep a valid longitude verbatim (avoid float drift from re-normalizing).
    const lon = Math.abs(pair[1]) <= 180 ? pair[1] : normalizeLongitude(pair[1]);
    const normalized: [number, number] = [pair[0], lon];
    if (!isValidLatLon(normalized)) return;
    const changed =
      !origin || origin[0] !== normalized[0] || origin[1] !== normalized[1];
    setOrigin(normalized);
    setOriginInput(formatLatLon(normalized));
    setPlacing(false);
    try {
      localStorage.setItem(ORIGIN_STORAGE_KEY, JSON.stringify(normalized));
      setNote(message);
    } catch {
      setNote('本次有效，浏览器未保存');
    }
    focusOnVec(geoToVec(normalized));
    autoPlayRef.current = true;
    if (!changed) {
      // Same coordinates do not change the route signature: preview now.
      autoPlayRef.current = false;
      const vecs = drawDataRef.current.routeVecs;
      if (canvasReady && !reducedMotionRef.current && vecs && vecs.length >= 2) {
        startAnimation(vecs);
      } else {
        draw();
      }
    }
  };

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const pair = parseLatLon(originInput);
    if (!pair) {
      setNote('请输入纬度 −90 至 90，经度 −180 至 180');
      return;
    }
    commitOrigin(pair, '机器起点已设置 · 仅保存在此浏览器');
  };

  const handlePlace = () => {
    stopAnimation();
    const next = !placing;
    setPlacing(next);
    setNote(
      next
        ? '请在球面点选机器所在位置，可先拖动旋转。'
        : '也可以直接填写机器坐标。',
    );
  };

  const nearestNode = (clientX: number, clientY: number): string | null => {
    const canvas = canvasRef.current;
    if (!canvas) return null;
    const rect = canvas.getBoundingClientRect();
    let best = 12;
    let found: string | null = null;
    for (const hit of hitsRef.current) {
      const distance = Math.hypot(
        clientX - rect.left - hit.x,
        clientY - rect.top - hit.y,
      );
      if (distance < best) {
        best = distance;
        found = hit.key;
      }
    }
    return found;
  };

  const handlePointerDown = (event: ReactPointerEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas || !ctxRef.current) return;
    try {
      canvas.setPointerCapture(event.pointerId);
    } catch {
      // Pointer capture is optional (and unavailable in some test DOMs).
    }
    const cam = cameraRef.current;
    dragRef.current = {
      x: event.clientX,
      y: event.clientY,
      yaw: cam.yaw,
      pitch: cam.pitch,
      moved: false,
    };
  };

  const handlePointerMove = (event: ReactPointerEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const drag = dragRef.current;
    if (drag) {
      const dx = event.clientX - drag.x;
      const dy = event.clientY - drag.y;
      if (Math.hypot(dx, dy) < 4 && !drag.moved) return;
      drag.moved = true;
      stopAnimation();
      const cam = cameraRef.current;
      if (cam.radius <= 0) return;
      cam.yaw = drag.yaw - dx / cam.radius;
      cam.pitch = Math.max(-1.55, Math.min(1.55, drag.pitch + dy / cam.radius));
      draw();
      return;
    }
    if (placing) return;
    if (event.pointerType === 'mouse') {
      const key = nearestNode(event.clientX, event.clientY);
      if (hoveredRef.current === key) return;
      hoveredRef.current = key;
      canvas.title = key
        ? (resolvedByKey.get(key)?.node.name ?? '')
        : '拖动旋转';
      if (key) selectNode(key, false, true);
    }
  };

  const handlePointerUp = (event: ReactPointerEvent<HTMLCanvasElement>) => {
    const drag = dragRef.current;
    dragRef.current = null;
    const canvas = canvasRef.current;
    if (!canvas) return;
    try {
      canvas.releasePointerCapture(event.pointerId);
    } catch {
      // Ignore missing pointer capture.
    }
    if (!drag || drag.moved) return;
    if (placing) {
      const rect = canvas.getBoundingClientRect();
      const cam = cameraRef.current;
      const localX = event.clientX - rect.left - cam.cx;
      const localY = cam.cy - (event.clientY - rect.top);
      const picked = unprojectSphere(
        localX,
        localY,
        cam.radius,
        cam.yaw,
        cam.pitch,
      );
      if (picked) {
        const rounded: [number, number] = [
          Number(picked[0].toFixed(2)),
          Number(normalizeLongitude(picked[1]).toFixed(2)),
        ];
        commitOrigin(rounded, '机器起点已设置 · 仅保存在此浏览器');
      }
      return;
    }
    const key = nearestNode(event.clientX, event.clientY);
    if (key) selectNode(key, true, true);
  };

  const handlePointerLeave = () => {
    hoveredRef.current = null;
    if (canvasRef.current) canvasRef.current.title = '拖动旋转';
  };

  const canPlay = canvasReady && routeVecs !== null && routeVecs.length >= 2;
  const selectedLabel = selected?.node.name ?? '—';

  return (
    <Card title="节点地球仪">
      <div className="grid items-center gap-6 lg:grid-cols-[1.35fr_1fr]">
        <div className="relative min-w-0">
          <canvas
            ref={canvasRef}
            aria-label="拖动旋转地球，悬停或轻触节点预览往返路径"
            className={cn(
              'block w-full touch-none rounded-md border border-border',
              placing ? 'cursor-crosshair' : 'cursor-grab',
            )}
            style={{
              height: 'clamp(320px, 36vw, 460px)',
              background:
                'radial-gradient(ellipse, var(--pp-color-surface-muted), var(--pp-color-surface) 72%)',
            }}
            onPointerDown={handlePointerDown}
            onPointerMove={handlePointerMove}
            onPointerUp={handlePointerUp}
            onPointerLeave={handlePointerLeave}
            onPointerCancel={() => {
              dragRef.current = null;
            }}
          />
          {canvasState === 'unsupported' ? (
            <div className="absolute inset-0 flex items-center justify-center rounded-md border border-border bg-surface-muted p-6 text-center text-sm text-text-muted">
              当前环境不支持 Canvas 绘制；地球仪已降级，节点统计与路线仍可使用。
            </div>
          ) : null}
        </div>

        <div className="grid min-w-0 gap-3 break-words">
          <div>
            <strong
              className="block text-sm font-semibold text-text"
              data-testid="globe-count"
            >
              {countText}
            </strong>
            <div className="mt-1 text-xs text-text-muted">
              拖动旋转 · 悬停或轻触节点 · 同址可在下方切换
            </div>
          </div>

          <form className="flex flex-wrap items-end gap-2" onSubmit={handleSubmit}>
            <label className="min-w-0 flex-1 basis-full sm:basis-auto">
              <span className="block text-xs text-text-muted">
                机器位置（纬度, 经度）
              </span>
              <Input
                className="mt-1.5"
                aria-label="机器纬度和经度"
                placeholder="例如 31.23, 121.47"
                value={originInput}
                onChange={(event) => setOriginInput(event.target.value)}
                inputSize="sm"
              />
            </label>
            <Button type="submit" variant="outline" size="sm">
              设置
            </Button>
            <Button
              type="button"
              variant={placing ? 'primary' : 'outline'}
              size="sm"
              aria-pressed={placing}
              onClick={handlePlace}
            >
              球面选点
            </Button>
          </form>

          <div className="text-xs text-text-muted" data-testid="globe-note">
            {note}
          </div>

          <Select
            aria-label="选择节点"
            value={selectedKey ?? ''}
            placeholder={selectedKey === null ? '暂无节点' : undefined}
            disabled={resolved.length === 0}
            onChange={(event) => {
              const key = event.target.value;
              if (key) selectNode(key, true, true);
            }}
            options={nodeOptions}
          />

          {paths.length >= 2 ? (
            <Select
              aria-label="选择链路"
              value={String(activeRouteIndex)}
              onChange={(event) => {
                stopAnimation();
                autoPlayRef.current = true;
                setRouteIndex(Number(event.target.value));
              }}
              options={pathOptions}
            />
          ) : null}

          <div className="text-sm leading-relaxed text-text" data-testid="globe-route">
            {routeText || '选择一个已定位节点后显示路线。'}
            {selected ? (
              <span className="block text-xs text-text-muted">
                当前节点：{selectedLabel}
                {selected.position
                  ? selected.estimated
                    ? '（按国家/地区质心估算）'
                    : '（实测坐标）'
                  : '（未定位）'}
              </span>
            ) : null}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="primary"
              size="sm"
              disabled={!canPlay}
              onClick={playRoute}
            >
              播放往返
            </Button>
            <span className="text-xs text-text-muted" data-testid="globe-phase">
              {phase}
            </span>
          </div>

          <div className="text-xs text-text-muted">
            配置路径示意 · 位置取自节点画像坐标或国家/地区质心估算
          </div>
        </div>
      </div>
    </Card>
  );
}
