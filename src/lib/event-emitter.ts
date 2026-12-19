// lib/event-emitter.ts
/**
 * 事件处理器
 */
export type EventHandler = (...args: any[]) => void;

/**
 * 事件映射：事件名 -> 处理器签名
 */
export type EventMap = Record<string, EventHandler>;

/**
 * 自定义事件发射器（按事件映射做类型约束）
 * 实现了基本的事件监听、触发和移除功能
 */
export class CustomEventEmitter<T extends EventMap = EventMap> {
  /** 存储事件处理函数的映射 */
  private handlers: { [K in keyof T]?: Array<T[K]> } = {};

  /**
   * 注册事件监听器
   * @param event - 事件名称
   * @param handler - 事件处理函数
   * @return {this} 当前实例，用于链式调用
   */
  public on<K extends keyof T>(event: K, handler: T[K]): this {
    const list = (this.handlers[event] ??= []) as Array<T[K]>;
    list.push(handler);
    return this;
  }

  /**
   * 注册一次性事件监听器
   * 事件触发后自动移除
   * @param event - 事件名称
   * @param handler - 事件处理函数
   * @return {this} 当前实例，用于链式调用
   */
  public once<K extends keyof T>(event: K, handler: T[K]): this {
    // 创建一个包装函数
    const onceHandler = ((...args: any[]) => {
      try {
        // 执行原始处理函数
        (handler as EventHandler)(...args);
      } finally {
        // 无论处理函数是否抛异常，都移除监听器（emit 会吞掉异常，
        // 若不放在 finally 中，一次监听器在 handler 出错后将残留）
        this.off(event, onceHandler as T[K]);
      }
    }) as T[K];

    // 使用包装函数注册监听器
    return this.on(event, onceHandler);
  }

  /**
   * 移除事件监听器
   * 如果不提供处理函数，则移除该事件的所有监听器
   * @param event - 事件名称
   * @param handler - 可选的事件处理函数
   * @return {this} 当前实例，用于链式调用
   */
  public off<K extends keyof T>(event: K, handler?: T[K]): this {
    const list = this.handlers[event] as Array<T[K]> | undefined;

    if (!list) {
      return this;
    }

    if (handler) {
      // 移除特定的处理函数
      const next = list.filter(h => h !== handler);
      if (next.length > 0) {
        (this.handlers[event] as Array<T[K]>) = next;
      } else {
        delete this.handlers[event];
      }
    } else {
      // 移除该事件的所有处理函数
      delete this.handlers[event];
    }

    return this;
  }

  /**
   * 触发事件
   * @param event - 事件名称
   * @param args - 传递给事件处理函数的参数
   * @return {boolean} 如果事件有监听器并触发成功，返回 true；否则返回 false
   */
  public emit<K extends keyof T>(event: K, ...args: Parameters<T[K]>): boolean {
    const list = this.handlers[event] as Array<T[K]> | undefined;

    if (list && list.length > 0) {
      // 复制处理函数数组，防止在执行过程中被修改
      [ ...list ].forEach(handler => {
        try {
          (handler as EventHandler)(...args);
        } catch (err) {
          console.error(`Event handler error for ${String(event)}:`, err);
        }
      });
      return true;
    }

    return false;
  }

  /**
   * 获取特定事件或所有事件的监听器数量
   * @param event - 可选的事件名称，如果不提供则返回所有事件的监听器总数
   * @return {number} 监听器数量
   */
  public listenerCount(event?: keyof T): number {
    if (event) {
      return (this.handlers[event] as Array<T[keyof T]> | undefined)?.length || 0;
    }

    // 计算所有事件的监听器总数
    return Object.values(this.handlers).reduce((total, handlers) => {
      return total + (handlers?.length || 0);
    }, 0);
  }

  /**
   * 获取所有注册的事件名称
   * @return {Array<keyof T>} 事件名称数组
   */
  public eventNames(): Array<keyof T> {
    return Object.keys(this.handlers) as Array<keyof T>;
  }

  /**
   * 移除所有事件监听器
   * 如果提供事件名称，则只移除该事件的监听器
   * @param event - 可选的事件名称
   * @return {this} 当前实例，用于链式调用
   */
  public removeAllListeners(event?: keyof T): this {
    if (event) {
      delete this.handlers[event];
    } else {
      this.handlers = {};
    }

    return this;
  }
}
