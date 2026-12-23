/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.indexing.overlord.setup;

import javax.script.Bindings;
import javax.script.Compilable;
import javax.script.Invocable;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;

public class JavaScriptUtil
{
  /**
   * Compiles {@code function} and returns it as an implementation of {@code interfaceClass}.
   * <p>
   * The returned object is safe to call from several threads at once. The compiled function runs in a single GraalJS
   * context, which different threads may use, but not at the same time: an overlapping call fails with
   * "Multi threaded access requested by thread ... but is not allowed for language(s) js". Selector strategies are
   * called concurrently, for example by the Jetty threads of the Router, so calls are serialized.
   */
  public static <T> T compileSelectorFunction(Class<T> interfaceClass, String function)
  {
    final ScriptEngine engine = new ScriptEngineManager().getEngineByName("javascript");
    Bindings bindings = engine.getBindings(ScriptContext.ENGINE_SCOPE);
    bindings.put("polyglot.js.nashorn-compat", true);
    try {
      ((Compilable) engine).compile("var apply = " + function).eval();
      return synchronizedInterface(interfaceClass, ((Invocable) engine).getInterface(interfaceClass));
    }
    catch (ScriptException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Returns an implementation of {@code interfaceClass} that calls {@code delegate} while holding a lock, so that at
   * most one thread at a time runs code in the script context behind {@code delegate}.
   */
  private static <T> T synchronizedInterface(Class<T> interfaceClass, T delegate)
  {
    final Object lock = new Object();
    return interfaceClass.cast(
        Proxy.newProxyInstance(
            interfaceClass.getClassLoader(),
            new Class<?>[]{interfaceClass},
            (proxy, method, args) -> {
              synchronized (lock) {
                try {
                  return method.invoke(delegate, args);
                }
                catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              }
            }
        )
    );
  }
}
